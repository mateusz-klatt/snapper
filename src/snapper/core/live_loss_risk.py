"""Pure rules of the automatic live loss halt.

The live Kraken wallet has a sealed anchor equity. Every sample measures what
the account is worth now, and the loss is the difference. When two samples
close together show a loss at or above the limit, the live halt latches.

All amounts are EUR decimals. Every rule here resolves doubt on the side that
stops trading, see ``docs/operations.md`` for the operator's view.

Vocabulary:

- the *anchor* is the equity an admin sealed as the zero point of the loss
- a *reading* is one valuation of the account, Kraken's or Snapper's own
- *funding* is money that entered or left the account, see :func:`is_funding`
- an *outage* is the time since the last valid sample
"""

import re
from collections.abc import Iterable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_CEILING
from decimal import ROUND_FLOOR
from decimal import Context
from decimal import Decimal
from decimal import InvalidOperation
from decimal import Overflow
from decimal import localcontext
from itertools import groupby
from typing import Final
from typing import Literal

from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY

LIVE_WALLET_LOSS_LIMIT_EUR: Final[str] = "live_wallet_loss_limit_eur"
LIVE_WALLET_LOSS_LIMIT_DESCRIPTION: Final[str] = (
    "EUR loss since the sealed anchor that latches the live halt, above 0 and at most 50."
)
MAX_LOSS_LIMIT_EUR: Final[Decimal] = Decimal(50)

LIVE_LOSS_ANCHOR_MISSING: Final[str] = "live_loss_anchor_missing"
LIVE_LOSS_LIMIT_REACHED: Final[str] = "live_loss_limit_reached"
LIVE_LOSS_FUNDING_UNCONFIRMED: Final[str] = "live_loss_funding_unconfirmed"
LIVE_LOSS_SAMPLE_STALE: Final[str] = "live_loss_sample_stale"
LIVE_LOSS_STATE_UNAVAILABLE: Final[str] = "live_loss_state_unavailable"
LIVE_LOSS_BUDGET_DISPLACED: Final[str] = "live_loss_budget_displaced"
"""Reset refusal: a live wallet still holds a budget on an account its newest sample does not name."""
LIVE_LOSS_RELEASE_INVALID: Final[str] = "live_loss_release_invalid"
"""Reset refusal: a named anchor is not a budget that the reset may close."""
LIVE_LOSS_REFUSAL_CODES: Final[frozenset[str]] = frozenset(
    {
        LIVE_LOSS_ANCHOR_MISSING,
        LIVE_LOSS_LIMIT_REACHED,
        LIVE_LOSS_FUNDING_UNCONFIRMED,
        LIVE_LOSS_SAMPLE_STALE,
        LIVE_LOSS_STATE_UNAVAILABLE,
    }
)

SAMPLE_INTERVAL: Final[timedelta] = timedelta(seconds=20)
BREACH_RETAKE_DELAY: Final[timedelta] = timedelta(seconds=4)
"""Pause before the retake of a breaching sample. The rule allows 5 seconds."""

BREACH_RETAKE_SPAN: Final[timedelta] = timedelta(seconds=14)
"""How long invalid retakes repeat quickly, so that they spare Kraken's call counter."""

BREACH_WINDOW: Final[timedelta] = timedelta(seconds=60)
LEDGER_INTERVAL: Final[timedelta] = timedelta(seconds=35)
"""Reads the ledger with every second sample, so a sealable sample is always at hand."""

LEDGER_OVERLAP: Final[timedelta] = timedelta(minutes=30)
LEDGER_MAX_AGE: Final[timedelta] = timedelta(minutes=3)
"""Three missed ledger reads. Older evidence cannot rule out unseen funding."""

SEAL_MAX_AGE: Final[timedelta] = timedelta(seconds=60)
BLOCK_AFTER: Final[timedelta] = timedelta(minutes=2)
LATCH_AFTER: Final[timedelta] = timedelta(minutes=15)
CLOCK_SKEW: Final[timedelta] = timedelta(seconds=5)
"""Clock difference between hosts, or to Kraken, that is not a fault."""

READING_TOLERANCE_EUR: Final[Decimal] = Decimal(3)
INFLOW_TOLERANCE_EUR: Final[Decimal] = Decimal(5)
DUST_EUR: Final[Decimal] = Decimal("0.50")
_MATCH_TOLERANCE_EUR: Final[Decimal] = Decimal("0.01")

DERIVATIVES_LEDGER_RESULT_TYPES: Final[frozenset[str]] = frozenset(
    {"derivativesfuturestrade", "derivativesfundingratechange", "derivativesflexconversion"}
)
TRADING_LEDGER_TYPES: Final[frozenset[str]] = (
    frozenset({"trade", "fee", "margin", "rollover", "settled"}) | DERIVATIVES_LEDGER_RESULT_TYPES
)
"""Trading results that never count as funding."""

_MAX_LEDGER_TEXT: Final[int] = 64
_UNSIGNED_AMOUNT: Final[re.Pattern[str]] = re.compile(r"[0-9]+(?:\.[0-9]+)?")

_EARN_MOVES: Final = frozenset(
    {
        "allocation",
        "deallocation",
        "autoallocate",
        "migration",
        "spottostaking",
        "stakingfromspot",
        "stakingtospot",
        "spotfromstaking",
    }
)

CK_LIVE_LOSS_ANCHOR_KIND: Final[str] = "kind IN ('seal', 'funding', 're_anchor')"
CK_LIVE_LOSS_FUNDING_STATE: Final[str] = "state IN ('baseline', 'pending', 'confirmed')"
CK_LIVE_LOSS_OUTAGE_STEP: Final[str] = "step IN ('blind', 'latched')"

type AnchorKind = Literal["seal", "funding", "re_anchor"]

_DOWN: Final[Context] = Context(prec=50, rounding=ROUND_FLOOR)
_UP: Final[Context] = Context(prec=50, rounding=ROUND_CEILING)

type BreachVerdict = Literal["clear", "breach", "latch"]
type OutageStage = Literal["none", "block", "latch"]


@dataclass(frozen=True, slots=True)
class AssetMark:
    """The lowest current EUR price of one asset.

    Attributes:
        price_eur: EUR per unit.
        stale: Whether the price is older than the live price window.
    """

    price_eur: Decimal
    stale: bool = False


@dataclass(frozen=True, slots=True)
class Holding:
    """One account balance, including the amount that open orders hold.

    Attributes:
        asset: Canonical asset code.
        quantity: Units held. Only EUR may be negative.
        mark: Its EUR price, or None when no price is known.
    """

    asset: str
    quantity: Decimal
    mark: AssetMark | None

    @property
    def value_eur(self) -> Decimal | None:
        """Return the marked value, or None without a mark.

        Returns:
            EUR value.
        """
        if self.mark is None:
            return None
        with localcontext(_DOWN):
            return self.quantity * self.mark.price_eur


@dataclass(frozen=True, slots=True)
class EquityReading:
    """Both valuations of one sample and the equity they support.

    Attributes:
        kraken_eur: Kraken's own valuation.
        own_eur: Snapper's valuation at its own marks.
        invalid: Why the sample proves nothing, or None for a valid one.
    """

    kraken_eur: Decimal
    own_eur: Decimal
    invalid: str | None

    @property
    def equity_eur(self) -> Decimal:
        """Return the lower of the two readings.

        Returns:
            EUR equity.
        """
        return min(self.kraken_eur, self.own_eur)


@dataclass(frozen=True, slots=True)
class LedgerBalance:
    """What one account ledger entry says the balance of its asset became."""

    asset: str
    ledger_time: Decimal
    balance: Decimal
    change: Decimal
    trade_id: str | None = None


def account_holdings(
    balances: Mapping[str, Decimal], marks: Mapping[str, AssetMark]
) -> tuple[Holding, ...]:
    """Pair every non-zero balance with its mark. EUR is worth exactly one EUR.

    Args:
        balances: Units by canonical asset, with EUR and held amounts.
        marks: Known EUR prices.

    Returns:
        The holdings ordered by asset.
    """
    known = {**marks, SETTLEMENT_CURRENCY: AssetMark(Decimal(1))}
    return tuple(
        Holding(asset, quantity, known.get(asset))
        for asset, quantity in sorted(balances.items())
        if quantity
    )


def read_equity(
    kraken_eur: Decimal, unrealized_eur: Decimal, holdings: Iterable[Holding]
) -> EquityReading:
    """Compare Kraken's equity with the same account at Snapper's marks.

    An asset without a mark adds nothing to Snapper's reading. The two readings
    may still differ by at most the tolerance, so Kraken's own number bounds
    what that asset can be worth, and the lower reading leaves it out.

    Args:
        kraken_eur: All balances plus unrealized margin P&L, valued by Kraken.
        unrealized_eur: Unrealized P&L of the open margin positions.
        holdings: Every balance with its mark.

    Returns:
        Both readings and the reason the sample is invalid, if it is.
    """
    own, stale, negative = unrealized_eur, Decimal(0), False
    with localcontext(_DOWN):
        for item in holdings:
            value = item.value_eur
            negative |= item.asset != SETTLEMENT_CURRENCY and item.quantity < 0
            if value is None or item.mark is None:
                continue
            own += value
            stale += value if item.mark.stale else Decimal(0)
    reason = None
    if negative:
        reason = "negative_balance"
    elif stale >= DUST_EUR:
        reason = "stale_mark"
    elif abs(kraken_eur - own) > READING_TOLERANCE_EUR:
        reason = "readings_disagree"
    return EquityReading(kraken_eur, own, reason)


def holds_assets(holdings: Iterable[Holding]) -> bool:
    """Return whether the account holds more than dust outside EUR.

    Args:
        holdings: Every balance with its mark.

    Returns:
        True for a total of at least the dust limit, or any asset without a mark.
    """
    total = Decimal(0)
    for item in holdings:
        if item.asset == SETTLEMENT_CURRENCY:
            continue
        value = item.value_eur
        if value is None:
            return True
        total += abs(value)
    return total >= DUST_EUR


def has_unexplained_inflow(
    previous: Mapping[str, Decimal],
    current: Mapping[str, Decimal],
    marks: Mapping[str, AssetMark],
    ledger: Iterable[LedgerBalance] | None,
) -> bool:
    """Detect value that entered the account without a ledger entry to show for it.

    Compare gross increases at current prices. A fall in cash cannot offset
    acquired assets until a complete ledger explains both legs of the trade.
    This also covers a deposit spent before the next sample. A price move
    alone changes no quantity.

    Args:
        previous: Units by asset in the last valid sample.
        current: Units by asset now.
        marks: EUR prices of both sets of assets, where known.
        ledger: Entries of a complete ledger read made after the balances, or
            None without such a read.

    Returns:
        True when the sample must not be used.
    """
    prices = _fresh_prices(marks)
    moved = {
        asset: current.get(asset, Decimal(0)) - previous.get(asset, Decimal(0))
        for asset in {*previous, *current}
    }
    grown = {asset for asset, change in moved.items() if change > 0}
    with localcontext(_UP):
        inflow = sum(moved[asset] * prices.get(asset, Decimal(0)) for asset in grown)
    if inflow <= INFLOW_TOLERANCE_EUR and grown <= prices.keys():
        return False
    if ledger is None:
        return True
    entries = tuple(ledger)
    newest = _newest_balances(entries)
    required: dict[str, set[LedgerBalance]] = {asset: set() for asset in grown}
    if not _trades_reconciled(entries, required, previous, current, prices):
        return True
    return not all(
        _matches_balance(current.get(asset, Decimal(0)), prices.get(asset), newest.get(asset, ()))
        for asset, change in moved.items()
        if change
    )


def ledger_cut(
    entries: tuple[LedgerBalance, ...],
    previous: Mapping[str, Decimal],
    marks: Mapping[str, AssetMark],
    bounds: tuple[Decimal, Decimal],
) -> Decimal | None:
    """Locate the last valid sample in the ledger by its balances, not by its clock.

    The sample's balance read happened somewhere between ``bounds``: its start
    and its commit, each widened by the allowed clock skew. A posting before
    that read is already in the sample, so it must never pair with a later
    one. The latest ledger time within the bounds at which every balance in
    the walk equals the sample is the cut. It is never earlier than the read
    itself, so only postings after the read can explain a later change. A
    round trip that returns to the same balances inside the bounds moves the
    cut past it, which leaves its credits pending instead of exempt.

    Args:
        entries: Complete ledger walk.
        previous: Balances of the last valid sample.
        marks: Prices for the rounding tolerance.
        bounds: Earliest and latest ledger time of the balance read.

    Returns:
        The cut, or None when no moment within the bounds shows those balances.
    """
    low, high = bounds
    prices = _fresh_prices(marks)
    by_asset: dict[str, list[LedgerBalance]] = {}
    for entry in entries:
        by_asset.setdefault(entry.asset, []).append(entry)
    times = {entry.ledger_time for entry in entries if low <= entry.ledger_time <= high}
    for cut in sorted({low, *times}, reverse=True):
        if all(
            _matches_balance(
                previous.get(asset, Decimal(0)), prices.get(asset), _balances_at(rows, cut)
            )
            for asset, rows in by_asset.items()
        ):
            return cut
    return None


def _balances_at(rows: list[LedgerBalance], cut: Decimal) -> tuple[Decimal, ...]:
    """Return what one balance may have been after every posting up to the cut.

    Postings tied on time may have happened in any order, so each of them
    offers a candidate. Accepting any candidate can only move the cut later.
    """
    later = [row for row in rows if row.ledger_time > cut]
    if later:
        first = min(row.ledger_time for row in later)
        return tuple(row.balance - row.change for row in later if row.ledger_time == first)
    last = max(row.ledger_time for row in rows)
    return tuple(row.balance for row in rows if row.ledger_time == last)


def _fresh_prices(marks: Mapping[str, AssetMark]) -> dict[str, Decimal]:
    """Only fresh marks can bound inflows or allow priced rounding."""
    prices = {asset: mark.price_eur for asset, mark in marks.items() if not mark.stale}
    prices[SETTLEMENT_CURRENCY] = Decimal(1)
    return prices


def move_reconciled(
    entries: tuple[LedgerBalance, ...],
    legs: tuple[LedgerBalance, LedgerBalance],
    previous: Mapping[str, Decimal],
    current: Mapping[str, Decimal],
    marks: Mapping[str, AssetMark],
) -> bool:
    """Require both postings on continuous balance chains in this sample.

    Args:
        entries: Complete ledger walk.
        legs: Matched debit and credit on separate balances.
        previous: Last valid balances.
        current: Observed balances.
        marks: Prices for the rounding tolerance.

    Returns:
        Whether both legs and any trades funding them reconcile.
    """
    required = {leg.asset: {leg} for leg in legs}
    return _trades_reconciled(entries, required, previous, current, _fresh_prices(marks))


def _trades_reconciled(
    entries: tuple[LedgerBalance, ...],
    required: dict[str, set[LedgerBalance]],
    previous: Mapping[str, Decimal],
    current: Mapping[str, Decimal],
    prices: Mapping[str, Decimal],
) -> bool:
    """Trace every increase, then the debits paying for every trade credit.

    A sale grows EUR just as a purchase grows inventory. Always trace the
    counter-leg through its debit even when a deposit left that asset flat.
    A payment chain may itself contain a trade financed by a third asset.
    """
    by_asset: dict[str, list[LedgerBalance]] = {}
    debits: dict[str, set[LedgerBalance]] = {}
    for entry in entries:
        by_asset.setdefault(entry.asset, []).append(entry)
        if entry.trade_id is not None and entry.change < 0:
            debits.setdefault(entry.trade_id, set()).add(entry)
    checked: set[str] = set()
    while required:
        asset, payments = required.popitem()
        trade_ids = _trace_balance(
            by_asset.get(asset, []),
            previous.get(asset, Decimal(0)),
            current.get(asset, Decimal(0)),
            prices.get(asset),
            payments,
        )
        if trade_ids is None or not trade_ids <= debits.keys():
            return False
        for trade in trade_ids - checked:
            for debit in debits[trade]:
                required.setdefault(debit.asset, set()).add(debit)
        checked.update(trade_ids)
    return True


def _trace_balance(
    entries: list[LedgerBalance],
    previous: Decimal,
    current: Decimal,
    price: Decimal | None,
    payments: set[LedgerBalance],
) -> set[str] | None:
    """Return all trade credits on a continuous path back to the prior sample.

    Start with the closing balance and undo each posting at its own reported
    balance. Tied timestamps are ordered by the running balances. Rounding
    at the boundary must not accumulate as we follow the chain.
    """
    ordered = sorted(entries, key=lambda row: row.ledger_time, reverse=True)
    trade_ids: set[str] = set()
    for _, group in groupby(ordered, key=lambda row: row.ledger_time):
        tied = list(group)
        while tied:
            matched = min(tied, key=lambda row: abs(row.balance - current))
            if not _matches_balance(current, price, (matched.balance,)):
                return None
            tied.remove(matched)
            payments.discard(matched)
            if matched.change > 0 and matched.trade_id is not None:
                trade_ids.add(matched.trade_id)
            current = matched.balance - matched.change
            if not payments and _matches_balance(current, price, (previous,)):
                return trade_ids
    return None


def _matches_balance(actual: Decimal, price: Decimal | None, balances: tuple[Decimal, ...]) -> bool:
    """Accept an exact quantity or at most one cent of priced rounding."""
    return any(
        (
            balance == actual
            if price is None
            else abs(balance - actual) * price <= _MATCH_TOLERANCE_EUR
        )
        for balance in balances
    )


def _newest_balances(ledger: Iterable[LedgerBalance]) -> dict[str, tuple[Decimal, ...]]:
    """Return the balances of the newest entry of each asset, with every entry tied on time."""
    newest: dict[str, list[LedgerBalance]] = {}
    for entry in ledger:
        held = newest.setdefault(entry.asset, [])
        if held and entry.ledger_time > held[0].ledger_time:
            held.clear()
        if not held or entry.ledger_time == held[0].ledger_time:
            held.append(entry)
    return {asset: tuple(entry.balance for entry in held) for asset, held in newest.items()}


def is_derivatives_ledger_result(ledger_type: str, subtype: str, aclass: str) -> bool:
    """Tell whether a ledger entry is a currency futures-wallet result outside Spot cash.

    Args:
        ledger_type: Kraken's entry type.
        subtype: Kraken's entry subtype.
        aclass: Kraken's asset class.

    Returns:
        True when the entry has one of the three futures result types, empty subtype,
        and currency asset class.
    """
    return ledger_type in DERIVATIVES_LEDGER_RESULT_TYPES and subtype == "" and aclass == "currency"


def is_staking_reward(ledger_type: str, subtype: str, aclass: str, amount: str, fee: str) -> bool:
    """Tell whether a ledger entry has the shape of a staking reward credited to Spot cash.

    The shape proves neither the source nor the value of the credit. A caller that
    relaxes a check for it must stay safe if the entry turns out to be another credit.

    Args:
        ledger_type: Kraken's entry type.
        subtype: Kraken's entry subtype.
        aclass: Kraken's asset class.
        amount: Credit before the fee, as Kraken's decimal text.
        fee: Fee as Kraken's decimal text. Some rewards carry one.

    Returns:
        True for a ``staking`` entry with an empty subtype in the currency asset class,
        when the fee leaves a part of the credit. Malformed numbers give False.
    """
    if (ledger_type, subtype, aclass) != ("staking", "", "currency"):
        return False
    if any(
        len(text) > _MAX_LEDGER_TEXT or _UNSIGNED_AMOUNT.fullmatch(text) is None
        for text in (amount, fee)
    ):
        return False
    return Decimal(fee) < Decimal(amount)


def is_earn_move(ledger_type: str, subtype: str) -> bool:
    """Identify candidate Earn and staking transfers by posting type.

    Args:
        ledger_type: Kraken's entry type.
        subtype: Kraken's allocation or transfer detail.

    Returns:
        Whether the posting needs a matching leg to qualify as internal.
    """
    return ledger_type in {"earn", "staking", "transfer"} and subtype in _EARN_MOVES


def is_funding(ledger_type: str, subtype: str = "") -> bool:
    """Keep unknown transfers and rewards under review even on Earn balances.

    Args:
        ledger_type: Kraken's entry type.
        subtype: Kraken's allocation or transfer detail.

    Returns:
        Whether this type always needs review, independent of any matching leg.
    """
    return (
        ledger_type not in TRADING_LEDGER_TYPES
        and ledger_type != "collateralconversion"
        and not is_earn_move(ledger_type, subtype)
    )


def loss_eur(anchor: Decimal, equity: Decimal, pending_in: Decimal) -> Decimal:
    """Return the loss since the anchor while funding is still unconfirmed.

    Incoming funds that no admin confirmed are taken out of the equity, so they
    cannot hide a loss. Outgoing funds stay in the loss until confirmed. Each
    step rounds towards a larger loss at the precision of the readings.

    Args:
        anchor: Sealed equity.
        equity: Current equity.
        pending_in: Value of the unconfirmed incoming funds.

    Returns:
        The loss. A gain is negative.
    """
    with localcontext(_UP):
        return anchor - equity + pending_in


def funding_value_eur(amount: Decimal, price: Decimal) -> Decimal:
    """Value signed funding units at a mark, rounding towards a larger loss.

    An incoming value rounds up, so it takes more out of the equity. An
    outgoing value rounds towards zero, so it credits less to the anchor.

    Args:
        amount: Signed units.
        price: EUR per unit.

    Returns:
        The signed EUR value at the precision of the readings.
    """
    return _UP.multiply(amount, price)


def adjusted_anchor_eur(anchor: Decimal, amounts: Iterable[Decimal]) -> Decimal | None:
    """Move an anchor by confirmed funding at the precision of the readings.

    A sealed anchor can carry as many digits as a reading. Rounding goes
    upwards, which can only add to the loss. An amount that would vanish when
    rounded in either direction is refused, so nonzero adjustments remain
    represented in the anchor.

    Args:
        anchor: Current anchor equity.
        amounts: Signed confirmed EUR amounts.

    Returns:
        The moved anchor, or None when an amount vanishes or the sum overflows.
    """
    try:
        for amount in amounts:
            moved = _UP.add(anchor, amount)
            if amount and anchor in (moved, _DOWN.add(anchor, amount)):
                return None
            anchor = moved
    except Overflow:
        return None
    return anchor


def breach_verdict(
    loss: Decimal, limit: Decimal, requested_at: datetime, last_breach: datetime | None
) -> BreachVerdict:
    """Decide what one valid sample means for the halt.

    Args:
        loss: Loss of this sample.
        limit: Loss limit.
        requested_at: When this sample began.
        last_breach: When the newest earlier breaching sample began.

    Returns:
        ``latch`` for the second breaching sample within the window, even with
        samples below the limit between them, ``breach`` for a single one.
    """
    if loss < limit:
        return "clear"
    if last_breach is not None and timedelta(0) <= requested_at - last_breach <= BREACH_WINDOW:
        return "latch"
    return "breach"


def outage_stage(last_valid: datetime, now: datetime) -> OutageStage:
    """Measure how long the account has been invisible.

    Args:
        last_valid: When the last valid sample began.
        now: Evaluation time.

    Returns:
        ``block`` from 2 minutes and ``latch`` from 15 minutes. A sample from
        the future proves nothing and blocks.
    """
    age = now - last_valid
    if age >= LATCH_AFTER:
        return "latch"
    return "block" if age >= BLOCK_AFTER or age < -CLOCK_SKEW else "none"


def parse_loss_limit(value: str) -> Decimal:
    """Validate a loss limit an admin wants to set.

    Args:
        value: Decimal text.

    Returns:
        The limit.

    Raises:
        ValueError: Unless the value is above 0 and at most 50.
    """
    try:
        limit = Decimal(value.strip())
    except InvalidOperation as exc:
        raise ValueError("The loss limit must be a decimal number") from exc
    if not limit.is_finite() or not 0 < limit <= MAX_LOSS_LIMIT_EUR:
        raise ValueError("The loss limit must be above 0 and at most 50 EUR")
    return limit


def effective_loss_limit(value: str | None) -> Decimal:
    """Return the limit to enforce. A missing or invalid value means the default of 50.

    Args:
        value: Stored setting text, or None when it cannot be read.

    Returns:
        The loss limit.
    """
    try:
        return MAX_LOSS_LIMIT_EUR if value is None else parse_loss_limit(value)
    except ValueError:
        return MAX_LOSS_LIMIT_EUR


@dataclass(frozen=True, slots=True)
class FundingClaim:
    """One unconfirmed ledger entry and the evidence about its value.

    Attributes:
        asset: Canonical asset code.
        amount: Signed units of the entry, without its fee. A fee stays a loss.
        detected_eur: Highest fresh credit value or initial withdrawal value, if known.
        current_eur: Signed value at the current mark, if known.
        before_anchor: Whether the entry is no newer than the sealed sample.
    """

    asset: str
    amount: Decimal
    detected_eur: Decimal | None
    current_eur: Decimal | None
    before_anchor: bool = False

    @property
    def known_values(self) -> tuple[Decimal, ...]:
        """Return the known signed values of the entry.

        Returns:
            EUR values.
        """
        if self.asset == SETTLEMENT_CURRENCY:
            return (self.amount,)
        return tuple(v for v in (self.detected_eur, self.current_eur) if v is not None)


def pending_incoming_eur(claims: Iterable[FundingClaim]) -> Decimal | None:
    """Value the unconfirmed incoming funds at the higher of their known values.

    Args:
        claims: Unconfirmed entries.

    Returns:
        The EUR total to take out of the equity, or None when one is unknown.
    """
    total = Decimal(0)
    with localcontext(_UP):
        for claim in claims:
            if claim.amount <= 0:
                continue
            if not claim.known_values:
                return None
            total += max(claim.known_values)
    return total


def staking_allowance(claims: Iterable[tuple[str, FundingClaim]]) -> frozenset[str]:
    """Allocate the single staking allowance in detection order.

    Args:
        claims: Proven ledger IDs and their gross valuations, oldest first.

    Returns:
        IDs whose highest known gross values fit together under the budget cap.
    """
    total = Decimal(0)
    accepted = set()
    with localcontext(_UP):
        for ledger_id, claim in claims:
            value = pending_incoming_eur((claim,))
            if value is not None and value > 0 and total + value <= DUST_EUR:
                total += value
                accepted.add(ledger_id)
    return frozenset(accepted)


def confirmation_floor_eur(claim: FundingClaim) -> Decimal:
    """Return the conservative signed EUR adjustment for a ledger entry.

    The amount moves the anchor, so a lower one would grant new loss budget.
    Incoming funds count at least their highest known value. Outgoing funds
    count at most their lowest known value, and nothing at all when the value is
    unknown or when the sealed equity may already lack them.

    Args:
        claim: Entry to confirm.

    Returns:
        The adjustment. An EUR entry uses its exact units when eligible.
    """
    if claim.amount < 0 and (claim.before_anchor or not claim.known_values):
        return Decimal(0)
    return max(claim.known_values, default=Decimal(0))


def halt_reason(loss: Decimal, limit: Decimal, anchor: Decimal, holdings: Iterable[Holding]) -> str:
    """Write the reason of an automatic loss halt, within the latch column.

    Args:
        loss: Current loss.
        limit: Loss limit.
        anchor: Sealed equity.
        holdings: Every balance with its mark.

    Returns:
        At most 256 characters.
    """
    held = ", ".join(
        f"{item.quantity.normalize():f} {item.asset}"
        for item in holdings
        if item.asset != SETTLEMENT_CURRENCY
    )
    text = (
        f"Loss {loss:.2f} EUR reached the limit of {limit:.2f} EUR. "
        f"Anchor {anchor:.2f} EUR. Holdings: {held or 'none besides EUR'}"
    )
    return text if len(text) <= 256 else f"{text[:253]}..."
