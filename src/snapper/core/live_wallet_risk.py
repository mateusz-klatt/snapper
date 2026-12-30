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
    positions alone carry the fill. At least ten seconds lie between the last
    answer of the first and the first request of the second. One pair of
    snapshots closes at most one filled reservation, and no snapshot of that
    pair serves another close.

The executed quantity is counted in addition to the positions, so a fill can
count twice for a while. It can only refuse an order, never admit one.

The cap is checked when an order is admitted and again when it is sent. Later
price moves can take the positions above it.
"""

from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import InvalidOperation
from decimal import localcontext

from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import OrderExecution
from snapper.core.live_halt_risk import on_step
from snapper.core.live_halt_risk import remaining_claim
from snapper.core.live_margin_residual import BelowMinMarginClosePin
from snapper.core.live_margin_residual import MarginOpenPosition
from snapper.core.strategy_order_cap import CloseInventoryOwner
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderCommandEnum
from snapper.core.types import TradeSideEnum

LIVE_WALLET_MAX_EXPOSURE_EUR = "live_wallet_max_exposure_eur"
LIVE_WALLET_SETTLEMENT_DELAY_SECONDS = "live_wallet_settlement_delay_seconds"
LIVE_WALLET_DEFAULTS = {
    LIVE_WALLET_MAX_EXPOSURE_EUR: "100",
    LIVE_WALLET_SETTLEMENT_DELAY_SECONDS: "60",
}
LIVE_WALLET_EXPOSURE_CAP_EXCEEDED = "live_wallet_exposure_cap_exceeded"
LIVE_WALLET_EXPOSURE_UNVERIFIABLE = "live_wallet_exposure_unverifiable"
LIVE_WALLET_EXIT_NOT_COVERED = "live_wallet_exit_not_covered"
LIVE_SPOT_FINANCING_CONFLICT = "live_spot_financing_conflict"

SNAPSHOT_PAIR_GAP = timedelta(seconds=10)
"""Shortest time from the last answer of a snapshot to the request of the one that confirms it.

The snapshot before an order is read within about a second, so it can follow
another one almost at once. Kraken could then give the same outdated answer
twice, and the pair would prove no more than one snapshot.
"""

SETTLEMENT_CURRENCY = "EUR"
"""The currency exposure is measured in. Holding it is not exposure."""

UNNAMED_WALLET_ASSET = "unnamed asset"
"""Unidentifiable Kraken balance row that withholds all cash coverage and agreement."""

EARN_ASSET_SUFFIXES = (".F", ".S", ".M", ".B")
"""Documented Kraken Balance suffixes for Earn, staking, and yield-bearing holdings."""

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
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid wallet quantity") from exc
    if not result.is_finite() or result < 0:
        raise ValueError("Negative or nonfinite wallet quantity")
    return result


def spot_valuation_asset(asset: str) -> str:
    """Map Kraken Earn balances to their underlying spot asset for valuation only.

    Kraken ``Balance`` documents Earn and staking suffixes (``.F``, ``.S``,
    ``.M`` and ``.B``). Only those documented suffixes share the underlying
    spot mark; held or uncategorized codes such as ``EUR.HOLD`` or ``KFEE``
    keep their own identity so valuation fails closed without a catalog pair.

    Args:
        asset: Canonical balance currency code.

    Returns:
        Underlying spot asset for valuation, or ``asset`` unchanged.
    """
    if len(asset) > 2 and asset.endswith(EARN_ASSET_SUFFIXES):
        return asset[:-2]
    return asset


def is_settlement_currency_base(instrument: str) -> bool:
    """Identify a pair that trades the wallet's settlement currency as its base.

    Args:
        instrument: Native venue symbol.

    Returns:
        Whether the pair's base is the wallet's settlement currency.
    """
    return instrument.startswith(f"{SETTLEMENT_CURRENCY}-")


@dataclass(frozen=True, slots=True)
class RecoveryOrderTerms:
    """Order attributes checked for the recovery-refusal cash-sell exception.

    Attributes:
        exchange: Effective execution exchange.
        mode: Execution mode (``live`` or ``paper``).
        instrument: Native venue symbol.
        side: Order side (``buy`` or ``sell``).
        leverage: Margin leverage, or None for cash or futures.
        reduce_only: Whether the order requests venue-enforced reduce-only.
        wallet_public_id: Non-empty live wallet public id when known.
        command_type: Trade command verb (defaults to ``create`` on submit
            surfaces whose cancels use separate routes).
    """

    exchange: str
    mode: str
    instrument: str
    side: str
    leverage: int | None
    reduce_only: bool
    wallet_public_id: str | None = None
    command_type: str = "create"


def is_wallet_proved_cash_spot_sell(order: RecoveryOrderTerms) -> bool:
    """Return whether Kraken Spot live wallet admission can safely bound this order.

    When local position recovery fails certification, only an unlevered Kraken
    Spot live cash sell of a non-settlement base asset can safely pass because
    the executor's fenced send claim verifies the full holding against a fresh
    account snapshot and all sibling exit claims rather than the uncertified
    engine projection. Buys, settlement-currency base sales (``EUR-*``),
    margin, futures, paper, ``reduce_only``, and walletless orders stay
    refused.

    Args:
        order: Executable order attributes checked against the exception.

    Returns:
        True only when every wallet-proved cash-spot-sell constraint holds.
    """
    if order.command_type not in ("create", OrderCommandEnum.SUBMIT.value):
        return False
    if (
        order.exchange != ExchangeEnum.KRAKEN
        or order.mode != ExecutionModeEnum.LIVE
        or order.side != TradeSideEnum.SELL
    ):
        return False
    if order.leverage is not None or order.reduce_only or not order.wallet_public_id:
        return False
    normalized = order.instrument.upper().replace("/", "-")
    base, sep, quote = normalized.partition("-")
    return (
        bool(base.strip())
        and bool(sep)
        and bool(quote.strip())
        and not is_settlement_currency_base(normalized)
    )


@dataclass(frozen=True)
class WalletOrderTerms:
    """The executable material of one spot or margin order.

    Wallet working-order evidence does not require the reduce-only or post-only
    flags, so reservations reconcile it using the other terms.
    """

    instrument: str
    side: str
    order_type: str
    quantity: Decimal
    price: Decimal | None
    leverage: int | None
    reduce_only: bool = False
    post_only: bool = False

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
        """Name the holding used for exit eligibility and exposure accounting.

        Cash and margin are different products. A cash sell uses the held base
        asset, and a margin order uses the opposite margin side of its own pair.
        A cash limit buy of the settlement currency pays with the quote asset,
        so it uses that balance. A market buy of it has no price and names
        nothing. Other cash buys still claim quote custody for coverage checks.

        Returns:
            The holding key, or None.
        """
        if self.leverage is not None:
            return self.instrument, "short" if self.side == "buy" else "long"
        if is_settlement_currency_base(self.instrument):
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
        same = same and (other.post_only or not self.post_only)
        if self.price is None or other.price is None:
            return same and self.price == other.price and other.quantity <= self.quantity
        return same and other.price <= self.price and other.quantity <= self.quantity

    def document(self) -> JsonObject:
        """Serialize the terms without a binary floating-point conversion.

        Returns:
            The terms with exact decimal strings.
        """
        doc: JsonObject = {
            "instrument": self.instrument,
            "side": self.side,
            "order_type": self.order_type,
            "quantity": str(self.quantity),
            "price": None if self.price is None else str(self.price),
            "leverage": self.leverage,
            "reduce_only": self.reduce_only,
        }
        if self.post_only:
            doc["post_only"] = True
        return doc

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
            document.get("post_only") is True,
        )


@dataclass(frozen=True)
class WalletVenueOrder:
    """One order in Kraken's open set. Orders placed elsewhere may lack a client ID."""

    client_id: str | None
    terms: WalletOrderTerms
    filled: Decimal
    exchange_id: str


@dataclass(frozen=True)
class WalletUnreadableOrder:
    """An open order that was placed outside Snapper and whose open size is unknown.

    Attributes:
        exchange_id: Kraken's order ID.
        reason: Why the order can't be read.
        instrument: Native symbol of its pair, or None when that is unknown too.
    """

    exchange_id: str
    reason: str
    instrument: str | None = None

    def may_claim(self, holding: tuple[str, str]) -> bool:
        """Tell whether this order can take a part of a holding.

        An order uses the currencies or the margin position of its own pair. An
        order on an unknown pair can use anything.

        Args:
            holding: Key from :attr:`WalletOrderTerms.reduces`.

        Returns:
            Whether any part of the holding may belong to this order already.
        """
        if self.instrument is None:
            return True
        return holding[0] in {self.instrument, *self.instrument.split("-")}


type WalletExitClaim = WalletOrderTerms | WalletUnreadableOrder
"""What another order may take from a holding: a stated quantity, or any part of it."""


@dataclass(frozen=True)
class WalletWorkingOrders:
    """Kraken's complete open set, split by whether the open size of an order is known."""

    readable: tuple[WalletVenueOrder, ...] = ()
    unreadable: tuple[WalletUnreadableOrder, ...] = ()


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


def _require_disjoint_unresolved(balances: dict[str, Decimal], unresolved: dict[str, str]) -> None:
    """Forbid any asset from carrying both a usable balance and an unresolved fault."""
    overlap = sorted(balances.keys() & unresolved.keys())
    if overlap:
        raise ValueError(f"Unresolved wallet asset {overlap[0]} also has a balance")


@dataclass(frozen=True)
class WalletSpotTotals:
    """Usable positive non-settlement spot balances and any unresolved rows."""

    held: dict[str, Decimal]
    unresolved: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Reject overlapping usable and unresolved currency identities."""
        _require_disjoint_unresolved(self.held, self.unresolved)


@dataclass(frozen=True)
class WalletEvidence:
    """Account quantities and the complete open order set from one read.

    An unreadable order can open any amount, so no order that adds exposure may
    pass beside it. An exit may, unless the unreadable order can claim the same
    holding, see :func:`exit_claims`.
    """

    inventory: dict[str, Decimal]
    margin: dict[str, WalletMarginSize]
    orders: tuple[WalletVenueOrder, ...] = ()
    unresolved: dict[str, str] = field(default_factory=dict)
    unreadable_orders: tuple[WalletUnreadableOrder, ...] = ()
    margin_positions: tuple[MarginOpenPosition, ...] | None = None
    """Individual ``OpenPositions`` records when captured, or None for older snapshots."""

    def __post_init__(self) -> None:
        """Reject overlapping usable and unresolved currency identities."""
        _require_disjoint_unresolved(self.inventory, self.unresolved)

    @property
    def shows_open_orders(self) -> bool:
        """Tell whether any order works at Kraken, readable or not.

        Returns:
            True as soon as Kraken lists a single open order.
        """
        return bool(self.orders or self.unreadable_orders)

    def held(self, holding: tuple[str, str]) -> Decimal:
        """Read the size of one reducible holding.

        An unidentifiable balance fault makes every cash holding unproven so a
        nameless corrupt row cannot mask a duplicate or negative spot balance.

        Args:
            holding: Key from :attr:`WalletOrderTerms.reduces`.

        Returns:
            Held base units, zero when the venue lists none or cash is unproven.
        """
        name, kind = holding
        if kind == "spot":
            if UNNAMED_WALLET_ASSET in self.unresolved:
                return Decimal(0)
            return self.inventory.get(name, Decimal(0))
        size = self.margin.get(name, WalletMarginSize())
        return size.long if kind == "long" else size.short

    def agrees(self, other: WalletEvidence, terms: WalletOrderTerms) -> bool:
        """Check that two snapshots show the same position in the order's product.

        Agreement is exact equality of the quantities the order can move: every
        non-settlement leg of the traded pair for a cash order, or both the long
        and the short size of the pair for a margin order. An unresolved balance
        on either leg of a cash pair, or an unidentifiable balance row on either
        snapshot, prevents agreement. Nothing else is compared, so an unrelated
        identifiable asset or Earn accrual cannot prevent agreement.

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
            if UNNAMED_WALLET_ASSET in self.unresolved or UNNAMED_WALLET_ASSET in other.unresolved:
                return False
            legs = terms.instrument.split("-")
            if any(leg in self.unresolved or leg in other.unresolved for leg in legs):
                return False
            return all(
                self.held((leg, "spot")) == other.held((leg, "spot"))
                for leg in legs
                if leg != SETTLEMENT_CURRENCY
            )
        return all(
            self.held((terms.instrument, side)) == other.held((terms.instrument, side))
            for side in ("long", "short")
        )

    def document(self) -> JsonObject:
        """Serialize quantities without a binary floating-point conversion.

        A null inventory value makes readers that predate unresolved assets
        reject the snapshot instead of treating a missing balance as zero. A
        null order does the same for readers that predate unreadable orders.

        Returns:
            Account and open order quantities as exact decimal strings.
        """
        inventory: JsonObject = {key: str(value) for key, value in self.inventory.items()}
        inventory.update(dict.fromkeys(self.unresolved))
        orders: list[JsonValue] = [
            {
                "client_id": order.client_id,
                "terms": order.terms.document(),
                "filled": str(order.filled),
                "exchange_id": order.exchange_id,
            }
            for order in self.orders
        ]
        orders.extend(None for _ in self.unreadable_orders)
        document: JsonObject = {
            "inventory": inventory,
            "unresolved": dict(self.unresolved),
            "margin": {
                key: {"long": str(value.long), "short": str(value.short)}
                for key, value in self.margin.items()
            },
            "orders": orders,
            "unreadable_orders": [
                {
                    "exchange_id": order.exchange_id,
                    "reason": order.reason,
                    "instrument": order.instrument,
                }
                for order in self.unreadable_orders
            ],
        }
        if self.margin_positions is not None:
            document["margin_positions"] = [pos.document() for pos in self.margin_positions]
        return document

    @classmethod
    def from_document(cls, document: JsonObject) -> WalletEvidence:
        """Decode a persisted snapshot and refuse any malformed part.

        Args:
            document: Value written by :meth:`document`.

        Returns:
            Validated account quantities and open orders.
        """
        orders, unreadable = document["orders"], document.get("unreadable_orders", [])
        if not isinstance(orders, list) or not isinstance(unreadable, list):
            raise ValueError("Wallet snapshot order list is missing")
        if orders.count(None) != len(unreadable):
            raise ValueError("Wallet snapshot does not name each unreadable order")
        margin = {
            key: _decimal_values(sizes) for key, sizes in _mapping(document["margin"]).items()
        }
        reasons = _mapping(document.get("unresolved", {}))
        unresolved = {key: str(value) for key, value in reasons.items()}
        inventory = _mapping(document["inventory"]).copy()
        for asset in unresolved:
            if inventory.pop(asset, None) is not None:
                raise ValueError(f"Unresolved wallet asset {asset} also has a balance")
        raw_margin_positions = document.get("margin_positions")
        margin_positions: tuple[MarginOpenPosition, ...] | None = None
        if raw_margin_positions is not None:
            if not isinstance(raw_margin_positions, list):
                raise ValueError("Wallet snapshot margin_positions is not a list")
            margin_positions = tuple(
                MarginOpenPosition.from_document(_mapping(item)) for item in raw_margin_positions
            )
        return cls(
            _decimal_values(inventory),
            {key: WalletMarginSize(sizes["long"], sizes["short"]) for key, sizes in margin.items()},
            tuple(_venue_order(_mapping(order)) for order in orders if order is not None),
            unresolved,
            tuple(_unreadable_order(_mapping(order)) for order in unreadable),
            margin_positions,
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


def _unreadable_order(document: JsonObject) -> WalletUnreadableOrder:
    """Parse one named order of unknown size from a snapshot."""
    instrument = document["instrument"]
    return WalletUnreadableOrder(
        str(document["exchange_id"]),
        str(document["reason"]),
        None if instrument is None else str(instrument),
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
    answered_at: datetime | None = None
    """When the last answer arrived. Snapshots of earlier versions don't know it."""

    @property
    def stored_as_spent(self) -> bool:
        """Tell whether earlier versions of Snapper have to leave this snapshot out of a pair.

        They would accept any two agreeing snapshots in a row, however little
        time lies between them. So they may only pair the ones they took.

        Returns:
            Whether the snapshot is spent, or was taken by a version that stores
            the time of the last answer.
        """
        return self.spent or self.answered_at is not None

    def document(self) -> JsonObject:
        """Serialize the evidence, the time of the last answer and whether it is spent.

        Returns:
            The evidence document. Earlier versions ignore everything but the evidence.
        """
        document = self.evidence.document()
        if self.answered_at is not None:
            document["answered_at"] = self.answered_at.isoformat()
            document["closed_fill"] = self.spent
        return document

    @classmethod
    def from_document(
        cls, requested_at: datetime, account_id: str, document: JsonObject, *, spent: bool = False
    ) -> WalletSnapshot:
        """Decode a persisted snapshot and refuse any malformed part.

        Args:
            requested_at: When its first venue read began.
            account_id: Kraken account it was read from.
            document: Value written by :meth:`document`.
            spent: The mark stored beside the document, see :attr:`stored_as_spent`.
                If the document has the time of the last answer, it also says
                whether the snapshot is really spent.

        Returns:
            The validated snapshot.

        Raises:
            KeyError: If only one of the two parts that earlier versions don't
                store is there, or any other part is missing.
            ValueError: If the time of the last answer has no time zone or lies
                before the first request, if the two marks contradict each
                other, or if any other part is malformed.
        """
        evidence = WalletEvidence.from_document(document)
        if not document.keys() & {"answered_at", "closed_fill"}:
            return cls(requested_at, account_id, evidence, spent)
        answered_at = datetime.fromisoformat(str(document["answered_at"]))
        if answered_at.utcoffset() is None or answered_at < requested_at:
            raise ValueError("Wallet snapshot has an impossible time of its last answer")
        closed_fill = document["closed_fill"]
        if not isinstance(closed_fill, bool) or not spent:
            raise ValueError("Wallet snapshot has contradictory marks")
        return cls(requested_at, account_id, evidence, closed_fill, answered_at)

    def can_confirm(self, previous: WalletSnapshot | None) -> bool:
        """Tell whether enough time has provably passed since the previous snapshot.

        Earlier versions of Snapper did not store when the last answer arrived.
        Two of their snapshots keep what they have confirmed. Nobody knows how
        much time lies between one of them and a later one of this version.

        Args:
            previous: The snapshot taken immediately before, or None when that
                read failed, never happened or already closed another filled
                reservation.

        Returns:
            Whether equal evidence in both proves more than one of them.
        """
        if previous is None:
            return False
        if previous.answered_at is None:
            return self.answered_at is None
        return self.requested_at - previous.answered_at >= SNAPSHOT_PAIR_GAP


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
    close_inventory_owner: CloseInventoryOwner | None = None
    """Verified inventory owner whose inventory must cover the reserved sale at dispatch."""
    below_min_margin_close: bool = False
    """Whether reservation verified a below-minimum Kraken margin close via ``volume="0"``."""
    below_min_margin_pin: BelowMinMarginClosePin | None = None
    """Verified opening order, account, and strategy identity pinned at reservation."""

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

        Compare venue-observable terms so older snapshots without order flags
        reconcile with current reservations.

        Args:
            order: Order from Kraken's open set.

        Returns:
            Whether counting the venue order as well would be redundant.
        """
        return (
            order.client_id == self.client_id
            and self.send is not None
            and self.terminal is None
            and replace(
                self.terms, quantity=self.send.quantity, reduce_only=False, post_only=False
            ).covers(order.terms)
        )

    def next_fact(
        self, previous: WalletSnapshot | None, current: WalletSnapshot, delay: timedelta
    ) -> str | None:
        """Decide whether the current snapshot moves this reservation forward.

        Args:
            previous: The read immediately before the current one, or None when
                that read failed, was partial, never happened, already closed
                another filled reservation or ended too short a time ago.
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
        if not current.evidence.agrees(current.evidence, self.terms):
            return None
        if self.terminal.filled and not self.settled:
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
    evidence: WalletEvidence, reservations: Iterable[WalletReservation]
) -> list[WalletExitClaim]:
    """List what every other order may still take from the held quantities.

    A reservation claims everything it sent, or everything it reserved when
    nothing was sent, until it closes. Neither a partial execution nor
    Kraken's report of the end of the order shrinks that claim, because the
    balance may not show the execution yet. An exit that the rest does not
    cover waits for the reservation to close. Open orders placed outside
    Snapper claim their working remainder, or anything on their pair when they
    can't be read. Kraken would reject an exit that such an order blocks, and a
    protective plan ends with the rejection of its exit. So the exit waits here.
    Exposure still counts what :func:`pending_quantities` counts.

    Args:
        evidence: Current account snapshot.
        reservations: Reservations that still claim, without the candidate.

    Returns:
        The terms of every claim at its full quantity, and every unreadable order.
    """
    held = list(reservations)
    claims: list[WalletExitClaim] = [
        item.terms if item.send is None else replace(item.terms, quantity=item.send.quantity)
        for item in held
    ]
    claims.extend(evidence.unreadable_orders)
    for order in evidence.orders:
        remainder = order.terms.quantity - order.filled
        if remainder > 0 and not any(item.holds(order) for item in held):
            claims.append(replace(order.terms, quantity=remainder))
    return claims


def ended_evidence(terminal: WalletTerminal, execution: OrderExecution) -> str:
    """Compare Kraken's report of an ended order with its durable fill events.

    Every stated final must match Kraken's report. Only identified fills account
    for the total, but any fill row that shows more than the report disagrees.
    Every total is compared on the instrument's quantity step, see
    :func:`snapper.core.live_halt_risk.on_step`.

    Args:
        terminal: Kraken's terminal report of the order.
        execution: Identified fills and stated cumulative of the order.

    Returns:
        ``accounted`` when both totals agree and the fills reach them,
        ``disagrees`` when any final differs or a fill row exceeds Kraken's
        report, else ``missing``, while fills are still owed.
    """
    sizes = (terminal.filled, execution.executed, execution.cumulative, execution.floor)
    if any(
        size is not None and (not size.is_finite() or size < 0)
        for size in (*sizes, *execution.final_totals)
    ):
        return "disagrees"
    step = execution.step
    try:
        reported = on_step(terminal.filled, step)
        seen = on_step(max(execution.executed, execution.floor), step)
        if execution.conflicting_total(terminal.filled) is not None or remaining_claim(
            seen, reported
        ):
            return "disagrees"
        missing = remaining_claim(reported, on_step(execution.executed, step))
    except InvalidOperation:
        return "disagrees"
    return "missing" if missing else "accounted"


def uncovered_quantity(
    evidence: WalletEvidence, terms: WalletOrderTerms, pending: Sequence[WalletExitClaim]
) -> Decimal:
    """Return the part of an order that held inventory does not cover.

    Args:
        evidence: Current account snapshot.
        terms: Order asking to reduce a holding.
        pending: Every other counted order. Those that can use up the same
            holding are subtracted from it first. An unpriced buy sharing
            the quote custody, or an unreadable order that can claim the
            holding, makes the entire candidate quantity unproven.

    Returns:
        Zero for an exit covered in full, otherwise the uncovered part in units
        of the holding.
    """
    holding = terms.reduces
    if holding is None:
        return terms.consumed
    available = evidence.held(holding)
    for order in pending:
        claim = _holding_claim(order, holding)
        if claim is None:
            return terms.consumed
        available -= claim
    available = max(Decimal(0), available)
    return max(Decimal(0), terms.consumed - available)


def _holding_claim(order: WalletExitClaim, holding: tuple[str, str]) -> Decimal | None:
    """Measure an order's custody claim, with None for a claim of unknown size.

    A buy can spend its quote asset even when it opens exposure in its base. An
    unpriced cash buy and an unreadable order don't tell how much they claim.
    """
    if isinstance(order, WalletUnreadableOrder):
        return None if order.may_claim(holding) else Decimal(0)
    if order.leverage is None and order.side == "buy":
        _, _, quote = order.instrument.partition("-")
        if (quote, "spot") != holding:
            return Decimal(0)
        return None if order.price is None or order.price <= 0 else order.quantity * order.price
    return order.consumed if order.consumes == holding else Decimal(0)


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
