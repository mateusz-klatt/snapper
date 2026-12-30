"""Pure rules of the futures target keeper.

The keeper holds one small futures position per contract for one paper strategy. It opens
at most once a day, closes on the same day and sends market orders only. A loop reads the
database and Kraken, asks :func:`decide` and carries out the answer. Nothing in this module
reads, stores or sends.

Every doubt is resolved on the side that holds less:

- An opening order needs proof: fresh numbers from Kraken, no position, no open order and
  no earlier order that may still change something.
- A closing order needs no proof. It is reduce-only, so one too many does no harm.
- A position counts as closed only when its closing orders were executed, or when Kraken
  refuses a reduce-only order because there is nothing to reduce. A reply without a
  position is not enough, because a broken reply looks the same.

Vocabulary:

- a *record* is one thing that happened to one order, see :class:`KeeperRecord`. The
  records are never changed, and everything the keeper knows about itself follows from them
- a *round* is one position, from its opening order to its end. Round 0 of a day follows
  the strategy. The others are tests that an operator starts
- a *look* is one complete reading of the strategy, the platform and Kraken

A round knows its own end. So it can be closed after a restart without any settings, and
another process can tell from the records alone that it is still open.
"""

from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import ROUND_FLOOR
from decimal import Decimal
from typing import Final
from typing import Literal
from uuid import UUID
from uuid import uuid5
from zoneinfo import ZoneInfo

from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum

type KeeperMode = Literal["live", "dry_run"]
type KeeperPurpose = Literal["open", "close"]

SENT: Final[str] = "sent"
"""The order is about to leave. This record is committed before the order is sent."""

ACCEPTED: Final[str] = "accepted"
"""Kraken executed the order, at least in part, and said how much."""

EXPIRED: Final[str] = "expired"
"""The order was not executed because its deadline had passed, so it may be sent again."""

OPENING_EVIDENCE_EXPIRED: Final[str] = "opening evidence expired before sending"
OPENING_JOURNAL_CHANGED: Final[str] = "keeper journal changed before sending"

REFUSED: Final[str] = "refused"
"""Kraken executed nothing for any other reason."""

EMPTY: Final[str] = "empty"
"""Kraken refused a reduce-only order because there was nothing to reduce."""

FINISHED: Final[str] = "finished"
"""Nothing is left of the round. Its first opening order carries this record."""

FILL_PREFIX: Final[str] = "fill:"
"""Start of the event of a fill, followed by Kraken's ID of the fill."""

CK_FUTURES_KEEPER_MODE: Final[str] = "mode IN ('live', 'dry_run')"
CK_FUTURES_KEEPER_PURPOSE: Final[str] = "purpose IN ('open', 'close')"
CK_FUTURES_KEEPER_SIDE: Final[str] = "side IN ('buy', 'sell')"
CK_FUTURES_KEEPER_EVENT: Final[str] = (
    "event IN ('sent', 'accepted', 'expired', 'refused', 'empty', 'finished')"
    " OR event LIKE 'fill:%'"
)
CK_FUTURES_KEEPER_END: Final[str] = "(event = 'sent' AND purpose = 'open') = (ends_at IS NOT NULL)"
CK_FUTURES_KEEPER_ROUND: Final[str] = "round_number >= 0"
CK_FUTURES_KEEPER_ATTEMPT: Final[str] = "attempt >= 1"

MAX_EVENT_LENGTH: Final[int] = 80
"""Longest event that the table can store."""

SEND_WINDOW: Final[timedelta] = timedelta(seconds=20)
"""An opening order that could not leave for this long is dropped and counts as expired.

A closing order has no such limit, because late is better than never.
"""

ORDER_DEADLINE: Final[timedelta] = timedelta(seconds=10)
"""Time that Kraken gets to process an opening order after it has left.

A closing order has no deadline. A wrong clock must never keep a position open.
"""

ORDER_PAUSE: Final[timedelta] = timedelta(seconds=15)
"""Shortest time between two orders for one contract."""

SETTLE_TIME: Final[timedelta] = timedelta(seconds=60)
"""Time after which an opening order can no longer change anything, answered or not.

It is longer than the send window, the deadline and the allowed gap between the clocks
together. A closing order may still arrive later, but it can only reduce.
"""

MAX_LOOK_AGE: Final[timedelta] = timedelta(seconds=10)
MAX_PRICE_AGE: Final[timedelta] = timedelta(minutes=3)
MAX_CLOCK_GAP: Final[timedelta] = timedelta(seconds=5)
MAX_OPENING_ATTEMPTS: Final[int] = 2
BLIND_LOOKS: Final[int] = 2
"""Looks in a row without a position after which the keeper closes from its own records."""

STEADY_LOOKS: Final[int] = 2
"""Looks in a row with the same position that make it more than a passing state."""

TEST_DURATION: Final[timedelta] = timedelta(minutes=60)
"""Longest time that a test by hand holds its position."""

TEST_PATIENCE: Final[timedelta] = timedelta(minutes=5)
"""Time in which a test by hand has to open. Later its wish is out of date."""

ALARM_AFTER: Final[timedelta] = timedelta(minutes=15)
"""Time after the end of a round at which somebody has to be told that it is still open."""

ALARM_CLOSINGS: Final[int] = 3

NEWS_TIME: Final[timedelta] = timedelta(hours=1)
"""Time for which a trouble of a round is still reported after the round is over."""

TAKER_FEE: Final[Decimal] = Decimal("0.0005")
"""Fee that is assumed for an execution as long as its fill doesn't name one."""

MAX_VALUE_USD: Final[Decimal] = Decimal(25)
"""Largest value of one position that the owner has allowed. A setting can only lower it."""

_CLIENT_ORDER_IDS: Final[UUID] = UUID("0a73a192-dfb7-448c-ad39-c1a0c081a786")

_NOTHING: Final[Decimal] = Decimal(0)
_NO_TIME: Final[timedelta] = timedelta(0)

_ANSWERS: Final[tuple[str, ...]] = (ACCEPTED, EXPIRED, REFUSED, EMPTY)


def _require_finite(*amounts: Decimal | None) -> None:
    """Refuse NaN and infinity, which can't be compared with a limit."""
    if any(amount is not None and not amount.is_finite() for amount in amounts):
        raise ValueError("an amount must be a finite number")


@dataclass(frozen=True, slots=True)
class KeeperContract:
    """Order size rules of one contract.

    Attributes:
        step: Smallest size and smallest difference between two sizes.
        max_size: Largest size of a position with the largest allowed value, whatever the
            price says. It protects against a wrong price.
    """

    step: Decimal
    max_size: Decimal


KEEPER_CONTRACTS: Final[Mapping[str, KeeperContract]] = {
    "BTC-USD-PERP": KeeperContract(step=Decimal("0.0001"), max_size=Decimal("0.0008")),
    "ETH-USD-PERP": KeeperContract(step=Decimal("0.001"), max_size=Decimal("0.03")),
}


@dataclass(frozen=True, slots=True)
class KeeperScope:
    """Whose position this is.

    Attributes:
        wallet_public_id: Wallet with the futures account.
        mode: ``live``, or ``dry_run`` for orders that never leave.
        instrument: Canonical name of the contract.
    """

    wallet_public_id: str
    mode: KeeperMode
    instrument: str

    def __post_init__(self) -> None:
        """Write the wallet's ID the way the database returns it.

        With another spelling the records of the wallet would not be found, and its open
        position would be forgotten.

        Raises:
            ValueError: The ID is not a UUID.
        """
        object.__setattr__(self, "wallet_public_id", str(UUID(self.wallet_public_id)))


@dataclass(frozen=True, slots=True)
class KeeperPlan:
    """What the keeper may do with one contract.

    Attributes:
        scope: Wallet, mode and contract.
        value_usd: Wanted value of the position.
        zone: Time zone of the three times.
        open_from: First moment of the day for an opening order.
        open_until: End of the time for opening orders.
        close_at: Moment from which the position is closed.
        equity_floor_usd: Value of the futures account that an opening order needs. It has
            to pay for all contracts at once, so that the keeper never uses leverage.
        loss_limit_usd: Own loss after which nothing is opened any more.
    """

    scope: KeeperScope
    value_usd: Decimal
    zone: ZoneInfo
    open_from: time
    open_until: time
    close_at: time
    equity_floor_usd: Decimal
    loss_limit_usd: Decimal

    def __post_init__(self) -> None:
        """Refuse a plan that could hold too much or too long.

        Raises:
            ValueError: The contract is unknown, an amount is out of bounds or the times are
                not in order.
        """
        _require_finite(self.value_usd, self.equity_floor_usd, self.loss_limit_usd)
        if self.scope.instrument not in KEEPER_CONTRACTS:
            raise ValueError(f"{self.scope.instrument} is not a contract of the target keeper")
        if not _NOTHING < self.value_usd <= MAX_VALUE_USD:
            raise ValueError(f"value_usd must be above 0 and at most {MAX_VALUE_USD}")
        if self.equity_floor_usd < self.value_usd * len(KEEPER_CONTRACTS):
            raise ValueError("equity_floor_usd must pay for a position in every contract")
        if self.loss_limit_usd <= 0:
            raise ValueError("loss_limit_usd must be above 0")
        if not self.open_from < self.open_until < self.close_at:
            raise ValueError("open_from, open_until and close_at must follow each other")

    def moment(self, day: date, clock: time) -> datetime:
        """Return one of the plan's times on a day.

        Args:
            day: Calendar day in the zone of the plan.
            clock: Time on that day.

        Returns:
            The moment, with the zone of the plan.
        """
        return datetime.combine(day, clock, self.zone)

    def size_at(self, price: Decimal, largest: Decimal | None = None) -> Decimal:
        """Return the size that has the wanted value.

        A plan over a smaller value has a smaller largest size too, so a wrong price can't
        multiply it either.

        Args:
            price: Last price of the contract in USD, above zero.
            largest: Size of a test by hand, or None.

        Returns:
            A multiple of the step, rounded down. Zero if one step is too much.
        """
        contract = KEEPER_CONTRACTS[self.scope.instrument]
        limit = contract.max_size * self.value_usd / MAX_VALUE_USD
        size = min(self.value_usd / price, limit, limit if largest is None else largest)
        return (size / contract.step).to_integral_value(ROUND_FLOOR) * contract.step


@dataclass(frozen=True, slots=True)
class KeeperOrder:
    """Identity of one order.

    Attributes:
        scope: Wallet, mode and contract.
        trading_day: Day on which its round began, in the zone of the plan.
        round_number: 0 for the strategy, or the number of a test by hand.
        purpose: Whether it opens or closes the position.
        attempt: 1 for the first order of this purpose in the round.
    """

    scope: KeeperScope
    trading_day: date
    round_number: int
    purpose: KeeperPurpose
    attempt: int

    def __post_init__(self) -> None:
        """Refuse numbers that no order can have.

        Raises:
            ValueError: The round is below 0 or the attempt below 1.
        """
        if self.round_number < 0 or self.attempt < 1:
            raise ValueError("rounds are counted from 0 and attempts from 1")

    @property
    def client_order_id(self) -> str:
        """Return the ID that Kraken gets with the order.

        The same order has the same ID in every process and with every database, and Kraken
        refuses a second order with an ID that it knows. This doesn't protect against two
        processes that open different rounds.

        Returns:
            A UUID made from the identity.
        """
        identity = (
            self.scope.wallet_public_id,
            self.scope.mode,
            self.scope.instrument,
            self.trading_day.isoformat(),
            str(self.round_number),
            self.purpose,
            str(self.attempt),
        )
        return str(uuid5(_CLIENT_ORDER_IDS, "|".join(identity)))


@dataclass(frozen=True, slots=True)
class KeeperRecord:
    """One thing that happened to one order.

    Attributes:
        order: The order.
        event: One of the events above, or ``fill:`` with Kraken's ID of the fill.
        side: Side of the order.
        size: Wanted size of a sent order, and executed size of an accepted one or of a
            fill. Zero for every other event.
        happened_at: When it happened, by our clock. A fill has Kraken's time.
        price: Last known price of a sent order, and average price of an execution.
        fee: Fee of a fill in USD, if Kraken named one.
        reason: Why the order was sent, or what Kraken answered.
        ends_at: When the position has to be closed. Only a sent opening order has it.
    """

    order: KeeperOrder
    event: str
    side: TradeSide
    size: Decimal
    happened_at: datetime
    price: Decimal | None = None
    fee: Decimal | None = None
    reason: str = ""
    ends_at: datetime | None = None

    def __post_init__(self) -> None:
        """Refuse an execution without a size or a price, and what can't be stored.

        An unknown price would falsify the result. A size of zero would end a round although
        nobody knows whether its order was executed.

        Raises:
            ValueError: Size or price of an execution is missing or not above zero, an amount
                is not finite, or the event is too long.
        """
        _require_finite(self.size, self.price, self.fee)
        if len(self.event) > MAX_EVENT_LENGTH:
            raise ValueError("the event is too long")
        is_execution = self.event == ACCEPTED or self.event.startswith(FILL_PREFIX)
        if is_execution and (self.size <= 0 or self.price is None or self.price <= 0):
            raise ValueError("an execution must have a size and a price")

    @property
    def value_usd(self) -> Decimal:
        """Return the size times the price.

        Returns:
            USD, or zero without a price.
        """
        return self.size * (self.price or _NOTHING)

    @property
    def fee_usd(self) -> Decimal:
        """Return the fee of an execution.

        Returns:
            The named fee in USD, or the usual one if there is none.
        """
        return self.value_usd * TAKER_FEE if self.fee is None else self.fee


@dataclass(frozen=True, slots=True)
class KeeperWait:
    """The answer that nothing has to be done now.

    Attributes:
        reason: What the keeper waits for, for the log.
    """

    reason: str


UNREAD: Final[KeeperWait] = KeeperWait("Kraken could not be read")
"""Everything else allows the opening order. Only Kraken's numbers are missing."""


@dataclass(frozen=True, slots=True)
class KeeperWish:
    """The position that the strategy or an operator wants.

    Attributes:
        side: Side of the position, or None for no position.
        decided_at: When it was decided. This names the day of its round.
        reason: Why, for the records.
        round_number: Round that the wish belongs to.
        size: Size of a test by hand. The strategy leaves it to the plan.
        close_opening: Exact first opening order for a durable manual close.
    """

    side: TradeSide | None
    decided_at: datetime
    reason: str
    round_number: int = 0
    size: Decimal | None = None
    close_opening: KeeperOrder | None = None

    def __post_init__(self) -> None:
        """Refuse a size that is no number.

        Raises:
            ValueError: The size is not finite.
        """
        _require_finite(self.size)


@dataclass(frozen=True, slots=True)
class KeeperPosition:
    """Kraken's position in the contract.

    Attributes:
        size: Size, below zero for a short position.
        read_at: Our clock when the request was sent.
        server_time: Kraken's clock in the reply.
        repeats: Looks in a row that showed this size, including this one.
        mark_price: Venue mark price when available.
        mark_at: Time of the mark when available.
        other_contract_present: Wallet exposure in a contract the keeper cannot value.
        other_contract_repeats: Consecutive looks confirming that exposure.
        other_contract_unreadable: At least one unsupported contract has an unreadable size.
    """

    size: Decimal
    read_at: datetime
    server_time: datetime
    repeats: int
    mark_price: Decimal | None = None
    mark_at: datetime | None = None
    other_contract_present: bool = False
    other_contract_repeats: int = 0
    other_contract_unreadable: bool = False

    def __post_init__(self) -> None:
        """Refuse a size that is no number.

        Raises:
            ValueError: The size is not finite.
        """
        _require_finite(self.size)


@dataclass(frozen=True, slots=True)
class KeeperAccount:
    """What only an opening order has to know.

    Attributes:
        read_at: Our clock when the first of these requests was sent.
        open_orders: Number of open orders for the contract.
        equity_usd: Value of the futures account.
        last_price: Last price of the contract.
        price_at: When that price was made.
        ticker_read_at: When the ticker request left, when known separately from the price.
    """

    read_at: datetime
    open_orders: int
    equity_usd: Decimal
    last_price: Decimal
    price_at: datetime
    ticker_read_at: datetime | None = None

    def __post_init__(self) -> None:
        """Refuse an amount that is no number.

        Raises:
            ValueError: The value of the account or the price is not finite.
        """
        _require_finite(self.equity_usd, self.last_price)


@dataclass(frozen=True, slots=True)
class KeeperLook:
    """One reading of the strategy, the platform and Kraken.

    Attributes:
        now: Our clock.
        wish: What is wanted, or None if nobody has said anything.
        obstacle: Why the platform allows no opening order, or None.
        result_usd: Result of all finished rounds of all contracts.
        position: Kraken's position, or None if it could not be read.
        blind_looks: Looks in a row without a position, including this one.
        account: The other numbers, or None if one of them could not be read.
    """

    now: datetime
    wish: KeeperWish | None = None
    obstacle: str | None = None
    result_usd: Decimal = _NOTHING
    position: KeeperPosition | None = None
    blind_looks: int = 0
    account: KeeperAccount | None = None

    @property
    def clock(self) -> datetime:
        """Return the time that decides when a round ends.

        Returns:
            The later one of our clock and Kraken's, so that a slow clock can't keep a
            position open.
        """
        return self.now if self.position is None else max(self.now, self.position.server_time)


@dataclass(frozen=True, slots=True)
class KeeperOrderState:
    """Everything that is known about one order.

    Attributes:
        order: The order.
        side: Its side.
        size: Its wanted size.
        sent_at: When it was sent, or the time of its oldest record if that one was lost.
        outcome: Event of Kraken's answer, or None without an answer.
        executed: Size that was certainly executed.
        value_usd: Value of that size at the price it was executed at.
        fee_usd: Fee for it.
        ends_at: When the position of an opening order has to be closed.
        admission_expired: The opening was never sent because its admission evidence changed or expired.
    """

    order: KeeperOrder
    side: TradeSide
    size: Decimal
    sent_at: datetime
    outcome: str | None
    executed: Decimal
    value_usd: Decimal
    fee_usd: Decimal
    ends_at: datetime | None
    admission_expired: bool = False

    @property
    def possible(self) -> Decimal:
        """Return the largest size that this order can have executed.

        Returns:
            The wanted size without an answer, else what was certainly executed.
        """
        return self.size if self.outcome is None else self.executed

    def is_settled(self, moment: datetime) -> bool:
        """Report whether the order could no longer change the position.

        Args:
            moment: Any time after the order was sent.

        Returns:
            True with an answer, and without one after a minute.
        """
        return self.outcome is not None or moment - self.sent_at >= SETTLE_TIME


@dataclass(frozen=True, slots=True)
class KeeperRound:
    """One position, from its opening order to its end.

    Attributes:
        openings: The opening orders, first attempt first. There is always one.
        closings: The closing orders, first attempt first.
        finished_at: Time of the record that says that nothing is left, or None without it.
    """

    openings: tuple[KeeperOrderState, ...]
    closings: tuple[KeeperOrderState, ...]
    finished_at: datetime | None

    @property
    def first(self) -> KeeperOrder:
        """Return the opening order that names the round.

        Returns:
            Identity of the first attempt.
        """
        return self.openings[0].order

    @property
    def side(self) -> TradeSide:
        """Return the side of the position.

        Returns:
            Side of the opening order.
        """
        return self.openings[0].side

    @property
    def last_sent_at(self) -> datetime:
        """Return when the newest order of the round was sent.

        Returns:
            Time of its first record.
        """
        return max(state.sent_at for state in (*self.openings, *self.closings))

    @property
    def last_closing(self) -> int:
        """Return the number of the last closing order that the records know.

        Returns:
            Its attempt, or 0 without one. The records of an order that was sent while the
            database was away can be lost, so there may be fewer orders than this.
        """
        return self.closings[-1].order.attempt if self.closings else 0

    @property
    def held(self) -> Decimal:
        """Return the size that is certainly still held, as far as the records know.

        Returns:
            Executed openings minus executed closings, not below zero.
        """
        return max(_NOTHING, _executed(self.openings) - _executed(self.closings))

    @property
    def possible(self) -> Decimal:
        """Return the largest size that the round can still hold.

        Returns:
            What the openings can have executed, minus executed closings, not below zero.
        """
        opened = sum((state.possible for state in self.openings), _NOTHING)
        return max(_NOTHING, opened - _executed(self.closings))

    @property
    def unproven(self) -> Decimal:
        """Return the size that has to be closed even if Kraken doesn't show it.

        Returns:
            The possible size. Zero once Kraken had nothing to reduce, at a time when the
            opening orders could no longer change that.
        """
        last = self.closings[-1] if self.closings else None
        if last is None or last.outcome != EMPTY:
            return self.possible
        return _NOTHING if self.openings[-1].is_settled(last.sent_at) else self.possible

    @property
    def is_over(self) -> bool:
        """Report whether the round needs nothing more.

        Returns:
            True once it is finished, and when no opening order can have executed anything.
        """
        return self.finished_at is not None or not any(state.possible for state in self.openings)

    @property
    def result_usd(self) -> Decimal:
        """Return the profit after fees of what was opened and closed.

        Returns:
            USD. A size that somebody else closed counts only with its fees.
        """
        fees = self.fees_usd
        opened, closed = _executed(self.openings), _executed(self.closings)
        matched = min(opened, closed)
        if not matched:
            return -fees
        paid = sum((state.value_usd for state in self.openings), _NOTHING) / opened
        received = sum((state.value_usd for state in self.closings), _NOTHING) / closed
        gain = (received - paid) * matched
        return (gain if self.side == TradeSideEnum.BUY else -gain) - fees

    @property
    def fees_usd(self) -> Decimal:
        """Sum execution fees already incurred by the round.

        Returns:
            Recorded or estimated paid fees in USD.
        """
        return sum((state.fee_usd for state in (*self.openings, *self.closings)), _NOTHING)

    @property
    def has_unknown_result(self) -> bool:
        """Report whether a finished round lacks evidence of what it traded.

        Returns:
            Whether the finished round's known executions leave a possible position unresolved.
        """
        possible = sum((state.possible for state in self.openings), _NOTHING)
        opened, closed = _executed(self.openings), _executed(self.closings)
        return self.finished_at is not None and not possible == opened == closed

    @property
    def ends_at(self) -> datetime:
        """Return when the position has to be closed.

        Returns:
            The time that was fixed with the opening order, or the time of that order if
            it is missing.
        """
        return self.openings[0].ends_at or self.openings[0].sent_at

    def is_overdue(self, now: datetime) -> bool:
        """Report whether somebody has to be told that the round is still open.

        This needs only the records, so another process can check it when the loop is dead.

        Args:
            now: Current time.

        Returns:
            True from 15 minutes after its end, as long as something can still be held.
        """
        is_open = not self.is_over and self.possible > 0
        return is_open and now >= self.ends_at + ALARM_AFTER


def _executed(states: Iterable[KeeperOrderState]) -> Decimal:
    """Add up what some orders have certainly executed."""
    return sum((state.executed for state in states), _NOTHING)


def _order_state(order: KeeperOrder, events: Mapping[str, KeeperRecord]) -> KeeperOrderState:
    """Put the records of one order together.

    Kraken's answer and its fills report the same executions. The fills name the fee, but
    they may arrive late, so the larger of the two sums counts.
    """
    records = events.values()
    first = events.get(SENT) or min(records, key=lambda record: record.happened_at)
    fills = [record for record in records if record.event.startswith(FILL_PREFIX)]
    accepted = [events[ACCEPTED]] if ACCEPTED in events else []
    filled, answered = (sum((item.size for item in some), _NOTHING) for some in (fills, accepted))
    best = fills if filled >= answered else accepted
    expired = events.get(EXPIRED)
    return KeeperOrderState(
        order=order,
        side=first.side,
        size=max(record.size for record in records),
        sent_at=first.happened_at,
        outcome=next((name for name in _ANSWERS if name in events), None),
        executed=max(filled, answered),
        value_usd=sum((record.value_usd for record in best), _NOTHING),
        fee_usd=sum((record.fee_usd for record in best), _NOTHING),
        ends_at=first.ends_at,
        admission_expired=expired is not None
        and expired.reason in (OPENING_EVIDENCE_EXPIRED, OPENING_JOURNAL_CHANGED),
    )


def read_rounds(records: Iterable[KeeperRecord]) -> tuple[KeeperRound, ...]:
    """Turn the records of one contract into its rounds.

    Args:
        records: Records in any order, all with the same scope. A record that comes twice,
            for example from the memory and from the database, counts once.

    Returns:
        The rounds in the order in which they were opened. A test by hand can come before
        the round of the strategy on the same day, or after it.
    """
    orders: dict[KeeperOrder, dict[str, KeeperRecord]] = {}
    for record in records:
        orders.setdefault(record.order, {}).setdefault(record.event, record)
    groups: dict[tuple[date, int], list[KeeperOrder]] = {}
    for order in sorted(orders, key=lambda item: item.attempt):
        groups.setdefault((order.trading_day, order.round_number), []).append(order)
    rounds = []
    for _, members in sorted(groups.items()):
        states = [_order_state(order, orders[order]) for order in members]
        openings = tuple(state for state in states if state.order.purpose == "open")
        closings = tuple(state for state in states if state.order.purpose == "close")
        ends = [
            orders[order][FINISHED].happened_at for order in members if FINISHED in orders[order]
        ]
        if openings:
            rounds.append(KeeperRound(openings, closings, min(ends, default=None)))
    return tuple(sorted(rounds, key=lambda item: item.openings[0].sent_at))


def total_result(rounds: Iterable[KeeperRound]) -> Decimal:
    """Add up what the keeper has earned.

    Args:
        rounds: Rounds of any contracts.

    Returns:
        USD after fees of all rounds that are over.
    """
    return sum((item.result_usd for item in rounds if item.is_over), _NOTHING)


def fresh_keeper_timestamp(at: datetime, now: datetime, max_age: timedelta) -> bool:
    """Report whether timestamped evidence is usable at the current look.

    Args:
        at: Time of the observation, with a timezone.
        now: Time of the current look, with a timezone.
        max_age: Maximum allowed time since observation.

    Returns:
        Whether the observation is no later than the look and no older than the limit.
    """
    return (
        at.utcoffset() is not None
        and now.utcoffset() is not None
        and _NO_TIME <= now - at <= max_age
    )


def current_keeper_position(position: KeeperPosition, now: datetime) -> bool:
    """Check position age and the venue's clock.

    Args:
        position: A position read from the venue.
        now: Clock of the current guard evaluation.

    Returns:
        Whether the position and its venue clock are current enough for ownership checks.
    """
    return (
        fresh_keeper_timestamp(position.read_at, now, MAX_LOOK_AGE)
        and position.server_time.utcoffset() is not None
        and _clock_gap(position) <= MAX_CLOCK_GAP
    )


def keeper_position_in_range(rounds: Sequence[KeeperRound], size: Decimal) -> bool:
    """Check whether keeper orders can explain a signed venue position.

    Args:
        rounds: Keeper journal for the contract.
        size: Current signed base size shown by the venue.

    Returns:
        Whether the size falls within the amounts the keeper could still hold.
    """
    parts = [_signed(item, item.possible) for item in rounds if not item.is_over]
    lowest = sum((min(part, _NOTHING) for part in parts), _NOTHING)
    highest = sum((max(part, _NOTHING) for part in parts), _NOTHING)
    return lowest <= size <= highest


def confirmed_keeper_rounds(
    rounds: Sequence[KeeperRound], position: KeeperPosition | None, now: datetime
) -> tuple[KeeperRound, ...] | None:
    """Reconcile a fresh venue position to known keeper inventory for one contract.

    Args:
        rounds: Keeper records for this wallet, mode, and contract.
        position: Current venue position, including a confirmed zero.
        now: Current look time.

    Returns:
        Open rounds with proven inventory, an empty tuple for a confirmed flat
        position, or None when ownership, freshness, or outstanding closing
        executions cannot be established.
    """
    if position is None or not current_keeper_position(position, now):
        return None
    unfinished = tuple(item for item in rounds if not item.is_over)
    if any(
        state.outcome is None and state.executed < state.size
        for item in unfinished
        for state in item.closings
    ):
        return None
    if any(item.held != item.possible for item in unfinished):
        return None
    held = tuple(item for item in unfinished if item.held)
    parts = tuple(_signed(item, item.held) for item in held)
    if position.size != sum(parts, _NOTHING) or any(
        part * position.size <= _NOTHING for part in parts
    ):
        return None
    return held


def decide(
    plan: KeeperPlan | None, rounds: Sequence[KeeperRound], look: KeeperLook
) -> KeeperRecord | KeeperWait:
    """Return the next step for one contract.

    The caller first stores the returned record. If its event is ``sent``, the caller then
    sends the order, reduce-only for a closing one, and stores Kraken's answer as another
    record. For an opening order the first record must be committed before the order leaves.
    Nothing may be sent if that record exists already, because then another process has sent
    the order.

    Two more things are up to the caller:

    - It asks for the fills of every order without an answer before it asks for the next
      step. A closing order without an answer and without a fill counts as not executed,
      so it is sent again. That could close a position that somebody else holds.
    - Only one loop may open positions of a wallet. Two loops that see different wishes
      would open two different rounds. Such rounds are closed one after the other, each at
      its own end.

    Args:
        plan: Plan of the contract, or None without valid settings. Then nothing is opened,
            but an open position is still closed.
        rounds: Everything the keeper has done with the contract, from :func:`read_rounds`.
        look: The current look.

    Returns:
        A record to store, or the reason to do nothing.
    """
    unfinished = [item for item in rounds if not item.is_over]
    if not unfinished:
        return KeeperWait("there is no plan") if plan is None else _open(plan, rounds, look)
    steps = [
        _close(item, rounds, look, reason)
        for item in unfinished
        if (reason := _reason_to_close(item, look)) is not None
    ]
    if not steps:
        ends_at = min(item.ends_at for item in unfinished)
        return KeeperWait(f"holding until {ends_at:%Y-%m-%d %H:%M %Z}")
    return next((step for step in steps if isinstance(step, KeeperRecord)), steps[0])


def _reason_to_close(current: KeeperRound, look: KeeperLook) -> str | None:
    """Return why the round has to end now, or None to hold it."""
    if look.clock >= current.ends_at:
        return "the time of the position is over"
    wish = look.wish
    if wish is None or wish.round_number != current.first.round_number:
        return None
    if wish.close_opening is not None and wish.close_opening != current.first:
        return None
    return None if wish.side == current.side else wish.reason


def _close(
    current: KeeperRound, rounds: Sequence[KeeperRound], look: KeeperLook, reason: str
) -> KeeperRecord | KeeperWait:
    """Close what is left of a round, or finish it once nothing is left."""
    if _is_too_soon(rounds, look):
        return KeeperWait("the last order is less than 15 seconds old")
    age = look.clock - current.last_sent_at
    position = look.position
    size = _NOTHING if position is None else _own_part(current, position)
    if size:
        return _closing_order(current, look, size, reason)
    if position is None and (look.blind_looks < BLIND_LOOKS or not current.unproven):
        return KeeperWait("Kraken's position could not be read")
    if current.unproven:
        return _close_unseen(current, look, reason)
    if position is None or position.repeats < STEADY_LOOKS or age < SETTLE_TIME:
        return KeeperWait("the position is closed, one more look has to confirm it")
    return KeeperRecord(current.first, FINISHED, current.side, _NOTHING, look.now, reason=reason)


def _is_too_soon(rounds: Iterable[KeeperRound], look: KeeperLook) -> bool:
    """Report whether the pause after the last order isn't over yet."""
    ages = (look.clock - item.last_sent_at for item in rounds)
    return any(_NO_TIME <= age < ORDER_PAUSE for age in ages)


def _close_unseen(current: KeeperRound, look: KeeperLook, reason: str) -> KeeperRecord | KeeperWait:
    """Close what the records know and Kraken doesn't show."""
    if not current.openings[-1].is_settled(look.clock):
        return KeeperWait("the opening order may still be executed")
    seen = "can't be read" if look.position is None else "shows no position"
    return _closing_order(current, look, current.unproven, f"{reason}, Kraken {seen}")


def _own_part(current: KeeperRound, position: KeeperPosition) -> Decimal:
    """Return how much of Kraken's position belongs to the round."""
    signed = position.size if current.side == TradeSideEnum.BUY else -position.size
    return max(_NOTHING, min(signed, current.possible))


def _closing_order(
    current: KeeperRound, look: KeeperLook, size: Decimal, reason: str
) -> KeeperRecord:
    """Build the record of the next closing order."""
    first = current.first
    order = KeeperOrder(
        first.scope, first.trading_day, first.round_number, "close", current.last_closing + 1
    )
    is_long = current.side == TradeSideEnum.BUY
    side = TradeSideEnum.SELL if is_long else TradeSideEnum.BUY
    price = None if look.account is None else look.account.last_price
    return KeeperRecord(order, SENT, side, size, look.now, price, reason=reason)


def _open(
    plan: KeeperPlan, rounds: Sequence[KeeperRound], look: KeeperLook
) -> KeeperRecord | KeeperWait:
    """Open the wanted position, or say what speaks against it."""
    wish = look.wish
    if wish is None or wish.side is None:
        return KeeperWait("no position is wanted")
    day = wish.decided_at.astimezone(plan.zone).date()
    attempt = _next_attempt(rounds, day, wish.round_number)
    if attempt is None:
        return KeeperWait("the opening order of this round has already been sent")
    if not _is_opening_time(plan, wish, day, look.now):
        return KeeperWait("it is not the time for opening orders")
    if _is_too_soon(rounds, look):
        return KeeperWait("the last order is less than 15 seconds old")
    position, account = look.position, look.account
    if look.obstacle is not None:
        return KeeperWait(look.obstacle)
    if position is None or account is None:
        return UNREAD
    price = account.last_price
    size = plan.size_at(price, wish.size) if price > 0 else _NOTHING
    obstacle = _find_obstacle(plan, look, position, account, size)
    if obstacle is not None:
        return KeeperWait(obstacle)
    is_test = wish.round_number > 0
    return KeeperRecord(
        KeeperOrder(plan.scope, day, wish.round_number, "open", attempt),
        SENT,
        wish.side,
        size,
        look.now,
        price,
        reason=wish.reason,
        ends_at=look.now + TEST_DURATION if is_test else plan.moment(day, plan.close_at),
    )


def _next_attempt(rounds: Sequence[KeeperRound], day: date, number: int) -> int | None:
    """Return the number of the next opening order of a round, or None if there is none."""
    for item in rounds:
        if (item.first.trading_day, item.first.round_number) == (day, number):
            is_unsent = all(state.outcome == EXPIRED for state in item.openings)
            last = item.openings[-1].order.attempt
            used = last - sum(state.admission_expired for state in item.openings)
            return last + 1 if is_unsent and used < MAX_OPENING_ATTEMPTS else None
    return 1


def _is_opening_time(plan: KeeperPlan, wish: KeeperWish, day: date, now: datetime) -> bool:
    """Report whether a wish of this day may still be fulfilled."""
    if wish.round_number > 0:
        return _NO_TIME <= now - wish.decided_at < TEST_PATIENCE
    start = plan.moment(day, plan.open_from)
    return start <= wish.decided_at and start <= now < plan.moment(day, plan.open_until)


def _find_obstacle(
    plan: KeeperPlan,
    look: KeeperLook,
    position: KeeperPosition,
    account: KeeperAccount,
    size: Decimal,
) -> str | None:
    """Return the first thing in Kraken's numbers that forbids an opening order."""
    checks = (
        (look.now - min(position.read_at, account.read_at) > MAX_LOOK_AGE, "too old numbers"),
        (_clock_gap(position) > MAX_CLOCK_GAP, "our clock and Kraken's differ"),
        (position.size != 0, "there is a position already"),
        (account.open_orders != 0, "there is an open order"),
        (look.result_usd <= -plan.loss_limit_usd, "the loss limit is reached"),
        (account.equity_usd < plan.equity_floor_usd, "the account holds too little"),
        (look.now - account.price_at > MAX_PRICE_AGE, "the last price is too old"),
        (size <= 0, "there is no usable price or size"),
    )
    return next((reason for is_true, reason in checks if is_true), None)


def _has_failed(item: KeeperRound, now: datetime) -> bool:
    """Report whether a round executed nothing and hasn't got another opening order in time."""
    if item.finished_at is not None or not item.is_over:
        return False
    first = item.first
    is_last = _next_attempt([item], first.trading_day, first.round_number) is None
    return is_last or now - item.last_sent_at >= SETTLE_TIME


def _is_unanswered(item: KeeperRound, now: datetime) -> bool:
    """Report whether nobody knows what became of the last opening order of a round."""
    last = item.openings[-1]
    return last.outcome is None and not last.executed and last.is_settled(now)


def _signed(item: KeeperRound, size: Decimal) -> Decimal:
    """Return a size of a round as Kraken shows it, below zero for a short position."""
    return size if item.side == TradeSideEnum.BUY else -size


def _clock_gap(position: KeeperPosition) -> timedelta:
    """Return the difference between our clock and Kraken's in one reply."""
    return abs(position.server_time - position.read_at)


def find_troubles(rounds: Sequence[KeeperRound], look: KeeperLook) -> tuple[str, ...]:
    """Return what the owner has to know now.

    Args:
        rounds: Everything the keeper has done with a contract, from :func:`read_rounds`.
        look: The current look.

    Returns:
        Stable codes, the most urgent first. Each stays as long as its cause, and for an hour
        if the round is over.
    """
    unfinished = [item for item in rounds if not item.is_over]
    news = [
        item
        for item in rounds[-1:]
        if look.now - (item.finished_at or item.last_sent_at) < NEWS_TIME
    ]
    size = steady_keeper_size(rounds, look.position, look.now)
    held = sum((_signed(item, item.held) for item in unfinished), _NOTHING)
    gap = _NO_TIME if look.position is None else _clock_gap(look.position)
    checks = (
        (any(item.is_overdue(look.clock) for item in unfinished), "still_open"),
        (any(item.last_closing >= ALARM_CLOSINGS for item in unfinished), "closing_fails"),
        (size is not None and not keeper_position_in_range(unfinished, size), "foreign_position"),
        (size == 0 and held != 0, "position_missing"),
        (any(_is_unanswered(item, look.now) for item in unfinished), "opening_unanswered"),
        (any(_has_failed(item, look.now) for item in news), "opening_failed"),
        (any(item.has_unknown_result for item in news), "result_unknown"),
        (gap > MAX_CLOCK_GAP, "clocks_differ"),
    )
    return tuple(code for is_true, code in checks if is_true)


def steady_keeper_size(
    rounds: Sequence[KeeperRound], position: KeeperPosition | None, now: datetime
) -> Decimal | None:
    """Return Kraken's position once consecutive looks agree and orders have settled.

    Args:
        rounds: Keeper journal for the contract.
        position: Latest position from Kraken.
        now: Clock for measuring time since the last order.

    Returns:
        Steady signed position size, or None while it is unknown or may still change.
    """
    if position is None or position.repeats < STEADY_LOOKS:
        return None
    is_quiet = all(now - item.last_sent_at >= SETTLE_TIME for item in rounds)
    return position.size if is_quiet else None
