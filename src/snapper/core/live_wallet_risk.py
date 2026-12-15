"""Gross EUR exposure policy for one Kraken account behind a live wallet.

Exposure is the sum of three counts: gross venue positions, the working
remainder of venue orders this wallet did not reserve, and every reservation
that is not closed. A reservation moves forward only:

1. Reserved. The full quantity counts.
2. Reported. Kraken named the order terminal with an explicit executed
    quantity. The full quantity still counts.
3. Settled. One complete account snapshot was requested at least the settlement
    delay after that report was received. Only the executed quantity counts.
4. Closed. A second, consecutive snapshot agrees with the previous one, so the
    positions alone carry the fill. One pair of snapshots closes at most one
    filled reservation, and no snapshot of that pair serves another close.

The executed quantity is counted in addition to the positions, so a fill can
count twice for a while. It can only refuse an order, never admit one.

The cap is checked when an order is admitted and again when it is sent. Later
price moves can take the positions above it.
"""

from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import localcontext

from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import OrderExecution
from snapper.core.live_halt_risk import on_step
from snapper.core.live_halt_risk import remaining_claim

LIVE_WALLET_MAX_EXPOSURE_EUR = "live_wallet_max_exposure_eur"
LIVE_WALLET_SETTLEMENT_DELAY_SECONDS = "live_wallet_settlement_delay_seconds"
LIVE_WALLET_DEFAULTS = {
    LIVE_WALLET_MAX_EXPOSURE_EUR: "100",
    LIVE_WALLET_SETTLEMENT_DELAY_SECONDS: "60",
}
LIVE_WALLET_EXPOSURE_CAP_EXCEEDED = "live_wallet_exposure_cap_exceeded"
LIVE_WALLET_EXPOSURE_UNVERIFIABLE = "live_wallet_exposure_unverifiable"
LIVE_WALLET_EXIT_NOT_COVERED = "live_wallet_exit_not_covered"

SETTLEMENT_CURRENCY = "EUR"
"""The currency exposure is measured in. Holding it is not exposure."""

ORDER_DEADLINE = timedelta(seconds=30)
"""How long after the send claim Kraken may still accept the order.

Kraken accepts a deadline from 2 to 60 seconds ahead of its own clock. An order
it accepts with this offset proves the local clock is at most 30 seconds ahead.
"""

MIN_SETTLEMENT_DELAY_SECONDS = 60 - int(ORDER_DEADLINE.total_seconds())
"""Smallest delay that outlasts the clock skew an accepted deadline allows."""

STALLED_FILL_AFTER = timedelta(minutes=10)
"""How long after its terminal report a filled order may wait to close unnoticed."""

_EXPOSURE_CONTEXT = Context(prec=50, rounding=ROUND_CEILING)


def wallet_decimal(value: object) -> Decimal:
    """Reject absent, negative and nonfinite sizes before exposure accounting.

    Args:
        value: Raw venue or persisted numeric evidence.

    Returns:
        The exact finite nonnegative quantity.
    """
    if not isinstance(value, (str, int, float, Decimal)) or isinstance(value, bool):
        raise ValueError("Missing or invalid wallet quantity")
    result = Decimal(str(value))
    if not result.is_finite() or result < 0:
        raise ValueError("Negative or nonfinite wallet quantity")
    return result


@dataclass(frozen=True)
class WalletOrderTerms:
    """The executable material of one spot or margin order.

    Kraken does not state the reduce-only flag of an open order, so orders read
    from the venue carry False.
    """

    instrument: str
    side: str
    order_type: str
    quantity: Decimal
    price: Decimal | None
    leverage: int | None
    reduce_only: bool = False

    def __post_init__(self) -> None:
        """Require an identified instrument, a side and a positive size."""
        if not self.instrument or self.side not in {"buy", "sell"} or not self.quantity:
            raise ValueError("Invalid live wallet order terms")

    @property
    def asset(self) -> str:
        """Name the asset whose balance carries the exposure of a cash order.

        Returns:
            The base asset, or the quote when the pair trades the settlement
            currency itself.
        """
        base, _, quote = self.instrument.partition("-")
        return quote if base == SETTLEMENT_CURRENCY else base

    @property
    def consumes(self) -> tuple[str, str] | None:
        """Name the holding this order can use up.

        Cash and margin are different products. A cash sell uses the held base
        asset, and a margin order uses the opposite margin side of its own pair.
        A cash limit buy of the settlement currency pays with the quote asset,
        so it uses that balance. A market buy of it has no price and names
        nothing. Every other cash buy uses nothing that counts as an exit.

        Returns:
            The holding key, or None.
        """
        if self.leverage is not None:
            return self.instrument, "short" if self.side == "buy" else "long"
        if self.instrument.startswith(f"{SETTLEMENT_CURRENCY}-"):
            paying = self.side == "buy" and self.price is not None
            return (self.asset, "spot") if paying else None
        return None if self.side == "buy" else (self.asset, "spot")

    @property
    def reduces(self) -> tuple[str, str] | None:
        """Name the holding this order can only reduce.

        A margin order without reduce-only opens the opposite side once the
        position it faces is gone, so it never counts as an exit.

        Returns:
            The holding key, or None when the order can add exposure.
        """
        return None if self.leverage is not None and not self.reduce_only else self.consumes

    @property
    def consumed(self) -> Decimal:
        """Measure this order in units of the holding it uses up.

        Returns:
            The quantity, or its cost in the quote asset for a limit order in
            the settlement currency.
        """
        if self.leverage is None and self.price is not None and self.asset != self._base:
            return self.quantity * self.price
        return self.quantity

    @property
    def _base(self) -> str:
        """Return the base asset of the pair."""
        return self.instrument.partition("-")[0]

    def covers(self, other: WalletOrderTerms) -> bool:
        """Check that another order stays within these terms.

        Args:
            other: Order about to be sent, or reported by the venue.

        Returns:
            Whether it is the same product and side at no larger size or price.
            A reduce-only order is covered by the same order without the flag,
            never the other way round.
        """
        same = (self.instrument, self.side, self.order_type, self.leverage) == (
            other.instrument,
            other.side,
            other.order_type,
            other.leverage,
        )
        same = same and (other.reduce_only or not self.reduce_only)
        if self.price is None or other.price is None:
            return same and self.price == other.price and other.quantity <= self.quantity
        return same and other.price <= self.price and other.quantity <= self.quantity

    def document(self) -> JsonObject:
        """Serialize the terms without a binary floating-point conversion.

        Returns:
            The terms with exact decimal strings.
        """
        return {
            "instrument": self.instrument,
            "side": self.side,
            "order_type": self.order_type,
            "quantity": str(self.quantity),
            "price": None if self.price is None else str(self.price),
            "leverage": self.leverage,
            "reduce_only": self.reduce_only,
        }

    @classmethod
    def from_document(cls, document: JsonObject) -> WalletOrderTerms:
        """Decode persisted terms.

        Args:
            document: Value written by :meth:`document`.

        Returns:
            The validated terms.
        """
        price, leverage = document["price"], document["leverage"]
        if leverage is not None and not isinstance(leverage, int):
            raise ValueError("Invalid persisted wallet order leverage")
        return cls(
            str(document["instrument"]),
            str(document["side"]),
            str(document["order_type"]),
            wallet_decimal(document["quantity"]),
            None if price is None else wallet_decimal(price),
            leverage,
            document["reduce_only"] is True,
        )


@dataclass(frozen=True)
class WalletVenueOrder:
    """One order in Kraken's open set. Orders placed elsewhere may lack a client ID."""

    client_id: str | None
    terms: WalletOrderTerms
    filled: Decimal
    exchange_id: str


@dataclass(frozen=True)
class WalletOrderReport:
    """Kraken's own answer about one order. ``filled`` is None when it was not stated."""

    exchange_id: str
    terms: WalletOrderTerms
    working: bool
    filled: Decimal | None


@dataclass(frozen=True)
class WalletMarginSize:
    """Remaining long and short native units for one margin pair."""

    long: Decimal = Decimal(0)
    short: Decimal = Decimal(0)


@dataclass(frozen=True)
class WalletEvidence:
    """Account quantities and the complete open order set from one read."""

    inventory: dict[str, Decimal]
    margin: dict[str, WalletMarginSize]
    orders: tuple[WalletVenueOrder, ...] = ()

    def held(self, holding: tuple[str, str]) -> Decimal:
        """Read the size of one reducible holding.

        Args:
            holding: Key from :attr:`WalletOrderTerms.reduces`.

        Returns:
            Held base units, zero when the venue lists none.
        """
        name, kind = holding
        if kind == "spot":
            return self.inventory.get(name, Decimal(0))
        size = self.margin.get(name, WalletMarginSize())
        return size.long if kind == "long" else size.short

    def agrees(self, other: WalletEvidence, terms: WalletOrderTerms) -> bool:
        """Check that two snapshots show the same position in the order's product.

        Agreement is exact equality of the quantity the order moves: the spot
        balance of the traded asset for a cash order, or both the long and the
        short size of the pair for a margin order. Nothing else is compared, so
        a deposit, a fee or a trade in another asset cannot prevent agreement.

        A snapshot that misses the fill differs from one that shows it, so one
        stale snapshot on either side keeps the floor. The quantities are not
        compared with the fill itself: after a legitimate close both snapshots
        show the smaller or empty position, agree, and the floor ends. The
        price of that choice is the residual risk that Kraken serves the same
        stale position in two reads, both requested after the settlement delay.
        Each further pair of such reads can release one more order.

        Args:
            other: The snapshot taken immediately before or after this one.
            terms: Terms of the settled order.

        Returns:
            Whether both snapshots hold the same quantity.
        """
        if terms.leverage is None:
            holding = (terms.asset, "spot")
            return self.held(holding) == other.held(holding)
        return all(
            self.held((terms.instrument, side)) == other.held((terms.instrument, side))
            for side in ("long", "short")
        )

    def document(self) -> JsonObject:
        """Serialize quantities without a binary floating-point conversion.

        Returns:
            Account and open order quantities as exact decimal strings.
        """
        return {
            "inventory": {key: str(value) for key, value in self.inventory.items()},
            "margin": {
                key: {"long": str(value.long), "short": str(value.short)}
                for key, value in self.margin.items()
            },
            "orders": [
                {
                    "client_id": order.client_id,
                    "terms": order.terms.document(),
                    "filled": str(order.filled),
                    "exchange_id": order.exchange_id,
                }
                for order in self.orders
            ],
        }

    @classmethod
    def from_document(cls, document: JsonObject) -> WalletEvidence:
        """Decode a persisted snapshot and refuse any malformed part.

        Args:
            document: Value written by :meth:`document`.

        Returns:
            Validated account quantities and open orders.
        """
        orders = document["orders"]
        if not isinstance(orders, list):
            raise ValueError("Wallet snapshot order list is missing")
        margin = {
            key: _decimal_values(sizes) for key, sizes in _mapping(document["margin"]).items()
        }
        return cls(
            _decimal_values(document["inventory"]),
            {key: WalletMarginSize(sizes["long"], sizes["short"]) for key, sizes in margin.items()},
            tuple(_venue_order(_mapping(order)) for order in orders),
        )


def _mapping(value: object) -> JsonObject:
    """Require a JSON object inside a persisted snapshot."""
    if not isinstance(value, dict):
        raise ValueError("Wallet snapshot field is not an object")
    return value


def _decimal_values(value: object) -> dict[str, Decimal]:
    """Parse one quantity mapping from a snapshot."""
    return {key: wallet_decimal(raw) for key, raw in _mapping(value).items()}


def _venue_order(document: JsonObject) -> WalletVenueOrder:
    """Parse one open order from a snapshot."""
    client_id = document["client_id"]
    return WalletVenueOrder(
        None if client_id is None else str(client_id),
        WalletOrderTerms.from_document(_mapping(document["terms"])),
        wallet_decimal(document["filled"]),
        str(document["exchange_id"]),
    )


@dataclass(frozen=True)
class WalletSnapshot:
    """A complete read of one Kraken account, dated by when it was requested.

    ``spent`` marks a snapshot that already closed a filled reservation. It
    cannot be half of another pair.
    """

    requested_at: datetime
    account_id: str
    evidence: WalletEvidence
    spent: bool = False


@dataclass(frozen=True)
class WalletSend:
    """The irrevocable send claim: what went out, to which account, and until when."""

    account_id: str
    quantity: Decimal
    deadline: datetime


@dataclass(frozen=True)
class WalletTerminal:
    """The executed quantity Kraken stated for a terminal order, and when it arrived."""

    received_at: datetime
    filled: Decimal


@dataclass(frozen=True)
class WalletReservation:
    """One reservation that still counts towards exposure."""

    client_id: str
    terms: WalletOrderTerms
    upper_eur: Decimal
    send: WalletSend | None = None
    terminal: WalletTerminal | None = None
    settled: bool = False
    accepted: bool = False
    """Whether Kraken ever named this order, so its absence proves nothing."""
    unusable_report_at: datetime | None = None
    """When Kraken first reported a finished order without a usable executed quantity."""

    @property
    def counted(self) -> Decimal:
        """Return the base quantity this reservation still adds to exposure.

        Returns:
            The executed quantity once settled, otherwise everything that was
            sent, or everything that was reserved when nothing was sent.
        """
        if self.terminal is not None and self.settled:
            return self.terminal.filled
        return self.terms.quantity if self.send is None else self.send.quantity

    def holds(self, order: WalletVenueOrder) -> bool:
        """Check that this reservation already counts an open venue order in full.

        Args:
            order: Order from Kraken's open set.

        Returns:
            Whether counting the venue order as well would be redundant.
        """
        return (
            order.client_id == self.client_id
            and self.send is not None
            and self.terminal is None
            and replace(self.terms, quantity=self.send.quantity, reduce_only=False).covers(
                order.terms
            )
        )

    def next_fact(
        self, previous: WalletSnapshot | None, current: WalletSnapshot, delay: timedelta
    ) -> str | None:
        """Decide whether the current snapshot moves this reservation forward.

        Args:
            previous: The read immediately before the current one, or None when
                that read failed, was partial, never happened or already closed
                another filled reservation.
            current: A complete snapshot.
            delay: Settlement delay after the terminal report was received.

        Returns:
            ``settled``, ``closed`` or None.
        """
        if self.send is None or self.terminal is None:
            return None
        earliest = self.terminal.received_at + delay
        account = self.send.account_id
        if current.account_id != account or current.requested_at < earliest:
            return None
        if not self.terminal.filled:
            return "closed"
        if not self.settled:
            return "settled"
        if previous is None or previous.account_id != account or previous.requested_at < earliest:
            return None
        return "closed" if current.evidence.agrees(previous.evidence, self.terms) else None


@dataclass(frozen=True)
class WalletPendingOrder:
    """A quantity that may still change positions, with its EUR ceiling for that quantity."""

    terms: WalletOrderTerms
    upper_eur: Decimal


def pending_quantities(
    evidence: WalletEvidence, reservations: Iterable[WalletReservation]
) -> list[tuple[WalletOrderTerms, WalletReservation | None]]:
    """List every order quantity to count besides the positions.

    An open venue order is skipped only when a reservation already counts it in
    full. Orders placed outside Snapper, and venue orders larger than their
    reservation, count by their own working remainder.

    Args:
        evidence: Current account snapshot.
        reservations: Reservations that are not closed, without the candidate.

    Returns:
        Terms resized to the counted quantity and the reservation behind them.
    """
    held = list(reservations)
    pending: list[tuple[WalletOrderTerms, WalletReservation | None]] = [
        (replace(item.terms, quantity=item.counted), item) for item in held
    ]
    for order in evidence.orders:
        remainder = order.terms.quantity - order.filled
        if remainder > 0 and not any(item.holds(order) for item in held):
            pending.append((replace(order.terms, quantity=remainder), None))
    return pending


def exit_claims(
    evidence: WalletEvidence,
    reservations: Iterable[WalletReservation],
    ended: Mapping[str, OrderExecution],
    observed_at: datetime | None,
) -> list[WalletOrderTerms]:
    """List what every other counted order may still take from the held quantities.

    This is the coverage view of :func:`pending_quantities`. A reservation whose
    open venue order Kraken lists with an executed part claims only its
    remainder, see :func:`snapper.core.live_halt_risk.remaining_claim`, as the
    admission proof does. Open orders are read before positions, so the listed
    execution is already in the held quantity. A reservation that Kraken
    reported ended claims at most its reported execution once
    :func:`ended_evidence` accounts for it, and nothing once that execution
    has left the held quantity, so it is not counted twice. Exposure still
    counts the whole reservation.

    Args:
        evidence: Current account snapshot.
        reservations: Reservations that are not closed, without the candidate.
        ended: Durable execution evidence of reported orders, by client id.
        observed_at: When the snapshot was requested, or None when unknown.

    Returns:
        Terms resized to the quantity each order may still execute.
    """
    claims: list[WalletOrderTerms] = []
    for counted, reservation in pending_quantities(evidence, reservations):
        terms = counted
        if reservation is not None:
            reported = _reported_claim(reservation, ended, observed_at)
            if reported is not None and not reported:
                continue
            if reported is not None:
                terms = replace(counted, quantity=min(counted.quantity, reported))
        listed = [
            order.filled for order in evidence.orders if reservation and reservation.holds(order)
        ]
        remaining = remaining_claim(terms.quantity, max(listed, default=Decimal(0)))
        if remaining:
            claims.append(replace(terms, quantity=remaining))
    return claims


def ended_evidence(terminal: WalletTerminal, execution: OrderExecution) -> str:
    """Compare Kraken's report of an ended order with its durable fill events.

    The expected total is the larger of the executed quantity Kraken reported
    and any cumulative a durable event states. Only identified fills account
    for it, but any fill row that shows more than Kraken reported disagrees.
    Every total is compared on the instrument's quantity step, see
    :func:`snapper.core.live_halt_risk.on_step`.

    Args:
        terminal: Kraken's terminal report of the order.
        execution: Identified fills and stated cumulative of the order.

    Returns:
        ``accounted`` when both totals agree and the fills reach them,
        ``disagrees`` when the stated cumulative or any fill row exceeds
        Kraken's report, else ``missing``, while fills are still owed.
    """
    step = execution.step
    reported = on_step(terminal.filled, step)
    stated = reported if execution.cumulative is None else on_step(execution.cumulative, step)
    expected = max(reported, stated)
    seen = on_step(max(execution.executed, execution.floor), step)
    if stated != reported or remaining_claim(seen, expected):
        return "disagrees"
    return (
        "missing" if remaining_claim(expected, on_step(execution.executed, step)) else "accounted"
    )


def _reported_claim(
    reservation: WalletReservation,
    ended: Mapping[str, OrderExecution],
    observed_at: datetime | None,
) -> Decimal | None:
    """Return what a reported order may still take from the snapshot, once its events agree.

    Its durable events must account for Kraken's report, otherwise the whole
    reservation keeps its claim and this returns None. An order that executed
    nothing then takes nothing. Kraken's balances can trail its executions,
    so an order that executed claims what Kraken reported executed, and
    nothing only once its reservation is settled and the snapshot was
    requested after the report. It can never execute more than that.
    """
    terminal = reservation.terminal
    if terminal is None:
        return None
    execution = ended.get(reservation.client_id, OrderExecution(Decimal(0), None))
    if ended_evidence(terminal, execution) != "accounted":
        return None
    trails = not (
        reservation.settled and observed_at is not None and observed_at > terminal.received_at
    )
    return terminal.filled if terminal.filled and trails else Decimal(0)


def uncovered_quantity(
    evidence: WalletEvidence, terms: WalletOrderTerms, pending: Sequence[WalletOrderTerms]
) -> Decimal:
    """Return the part of an order that held inventory does not cover.

    Args:
        evidence: Current account snapshot.
        terms: Order asking to reduce a holding.
        pending: Every other counted order. Those that can use up the same
            holding are subtracted from it first.

    Returns:
        Zero for an exit covered in full, otherwise the uncovered part in units
        of the holding.
    """
    if terms.reduces is None:
        return terms.consumed
    promised = sum(
        (order.consumed for order in pending if order.consumes == terms.reduces), Decimal(0)
    )
    available = max(Decimal(0), evidence.held(terms.reduces) - promised)
    return max(Decimal(0), terms.consumed - available)


def wallet_exposure_eur(
    gross_positions: Decimal, evidence: WalletEvidence, pending: Iterable[WalletPendingOrder]
) -> Decimal:
    """Add the EUR ceiling of every pending quantity that can open exposure.

    A covered exit and the holding it sells are one exposure and count once. Held inventory is given to the cheapest eligible exits first. This leaves
    the most expensive possible short remainder charged to the wallet whatever
    order the exits fill in.

    Args:
        gross_positions: Fresh EUR value of held spot and gross margin positions.
        evidence: Account snapshot with the reducible holdings.
        pending: Counted order quantities and their EUR ceilings.

    Returns:
        Gross EUR exposure including pending orders.
    """
    used: dict[tuple[str, str], Decimal] = {}
    with localcontext(_EXPOSURE_CONTEXT):
        total = gross_positions
        for order in sorted(pending, key=lambda item: item.upper_eur / item.terms.consumed):
            uncovered = size = order.terms.consumed
            holding = order.terms.reduces
            if holding is not None:
                taken = used.get(holding, Decimal(0))
                offset = min(uncovered, evidence.held(holding) - taken)
                used[holding] = taken + offset
                uncovered -= offset
            total += order.upper_eur * uncovered / size
        return total
