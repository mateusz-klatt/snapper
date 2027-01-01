"""Settle closed trades with leverage against what Kraken posted for them.

Kraken lends the money or the coins for a trade with leverage, so they never pass through
the account. Its ledger only shows what the trade costs or brings:

- ``margin``: one row for each fill, with its fee and, if it closes a position, its result.
- ``collateralconversion``: the assets that Kraken took to pay for a ``margin`` row in EURC,
  and the EURC that it got for them. They have the time and the trade ID of that row.
- ``rollover``: a charge for a position that is open for hours.

For a pair against the euro, Kraken can lend the stablecoin EURC and exchange it one to one.
The ``margin`` row can therefore be in EURC instead of euros.

Only closed positions that start flat and end flat are accepted. T7 to T14 in
``tests/fixtures/margin_ledger_slice1.json`` show how the amounts of a single-open,
single-close trade fit together:

- The posted fee is the reported fee, rounded half up to the decimals of the posted asset.
- The posted result is the cost of the sale minus the cost of the purchase, rounded in the
  same way. A fill that opens a position has none.
- A row in EURC comes with a conversion that brings exactly the fee minus the result. Kraken
  takes euros, the traded coin or both for it.
- Euros were taken one to one, rounded to their last decimal. So half a unit of the euro is
  allowed, and one unit of EURC because the fee and the result are rounded as well.
- The coin was taken at the price of the trade, give or take 0.03%. The limit is 1%, less
  than the smallest fee that Kraken names for a conversion (1.5%).

A position may also open or close in several fills. For such a position, the sum of its
posted results (counting euros and EURC one to one) must match sales minus purchases within
half a posting unit per closing row, and each closing row's result must lie between the
result against the cheapest and the dearest opening before it (allowing half a posting unit
plus ``_REPORT_UNIT`` per fill so far). Fills of one market at the same time are accepted
when all of them share one side and no subset ends the position while another fill remains
at that time.

An opening fill may accrue ``rollover`` charges while it still has quantity after earlier
FIFO closes. A charge at the consuming close's timestamp is checked before that close.
A charge on a simultaneous opening requires positive quantity in every FIFO order.
Each charge must have zero amount and a positive fee in euros or EURC. Conversions
follow the fill rules, with up to 10% deviation from the opening price for the traded coin.
Charge ``k`` must occur at least ``k * 4 hours`` after the opening fill and stay at or below
0.04% of that fill's original cost plus one posting unit. Kraken documents the value
extended as the fee basis and leaves the calculation after a partial close unspecified.

Other shapes or failed bounds are refused under their own name:

- ``margin_split_opening_unproven``: a position with several openings and one closing fails
  the result sum or opening-price bounds.
- ``margin_partial_close_unproven``: a closing fill exceeds the open position, a single
  opening and single closing fill leave a residual open position, or a position with several
  closings fails the result sum or opening-price bounds.
- ``margin_position_open``: a position remains open at the end of the interval in any other
  residual shape (for example, an unclosed opening or multiple fills leaving a residual).
- ``margin_fill_order_unproven``: a charged opening could have been consumed in an order
  of simultaneous openings, or fills of one market at the same time mix purchases and
  sales, end a position while another fill of that market has the same time, or exceed the
  open position without proving within ``_SUBSET_STEP_LIMIT`` that no subset ended it.
- ``margin_rollover_unproven``: a rollover charge violates the grouping, asset, timing,
  remaining opening quantity, or 0.04% fee-cap rules.
- ``margin_conversion_unproven``: a row in EURC has no conversion or one with another amount,
  or there is a conversion for a row in euros.
- ``margin_conversion_rate_unproven``: Kraken took more or less than the limits allow.
- ``margin_third_asset_conversion_unproven``: Kraken took an asset from outside of the pair.
  That can cost up to 5%, and nothing here proves its price.

The ledger shows neither the size nor the cost of a trade with leverage, only the difference
between the costs of its two fills. An error that is the same in both fills stays hidden.

Sources:
    https://support.kraken.com/articles/margin-conversion-eea
    https://support.kraken.com/articles/202966956-settling-or-closing-a-spot-position-on-margin
    https://support.kraken.com/articles/206161568-what-are-the-fees-opening-and-rollover-for-trading-using-margin-
"""

import math
import re
from collections import Counter
from collections import deque
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from decimal import ROUND_HALF_UP
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from fractions import Fraction
from typing import Final
from typing import Literal

from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

LEVERAGE_TYPES: Final = frozenset({"margin", "collateralconversion", "rollover"})
"""Types of the rows that a trade with leverage leaves in the ledger."""
_CHARGED_IN: Final[Mapping[str, frozenset[str]]] = {"ZEUR": frozenset({"ZEUR", "EURC"})}
"""Assets in which Kraken books the fee and the result, by the second asset of the pair."""
_REPORT_UNIT: Final = Decimal("0.00001")
"""Kraken reports a cost or a fee with five decimals or more, and may have rounded it."""
_PRICE_LIMIT: Final = Decimal("0.01")
"""How far the price in a conversion may be from the price of the trade."""
_ROLLOVER_INTERVAL: Final = Decimal(14400)
"""Minimum elapsed seconds per rollover billing period (four hours)."""
_ROLLOVER_RATE_LIMIT: Final = Decimal("0.0004")
"""Upper bound on one rollover fee as a fraction of the opening fill's cost (0.04%)."""
_ROLLOVER_PRICE_LIMIT: Final = Decimal("0.10")
"""How far the coin price in a rollover conversion may be from the opening price (10%)."""
_BITSET_TARGET_LIMIT: Final = 65_536
"""Maximum reduced integer target evaluated via bitset DP before iterative pruned search."""
_SUBSET_MEMO_LIMIT: Final = 65_536
"""Maximum failed ``(group_index, remaining)`` states retained during subset search."""
_SUBSET_STEP_LIMIT: Final = 200_000
"""Maximum iterative subset-search steps before failing closed with ambiguity."""
_MITM_HALF_LIMIT: Final = 65_536
"""Maximum distinct subset sums per meet-in-the-middle half before bounded DFS fallback."""
_MODULAR_PRECHECKS: Final = (64, 9, 25)
"""Prime-power moduli checked before exact search to prune modular obstructions."""
_MAX_MOD_RESIDUES: Final = 4_096
"""Maximum distinct residues tracked per modulus during modular subset-sum prechecks."""
_PLAIN_DECIMAL: Final = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
"""Bounded plain decimal lexeme matching cash replay rules."""
_PLAIN_NONNEGATIVE: Final = re.compile(r"[0-9]+(?:\.[0-9]+)?")
"""Bounded nonnegative timestamp lexeme matching cash replay rules."""

type _SubsetStatus = Literal["found", "absent", "exhausted"]
type _StepKey = tuple[int, Decimal, int, int, str, str, str]


@dataclass(frozen=True)
class LeveragedTrade:
    """One local fill with Kraken's asset codes and the exact amounts that it reported."""

    refid: str
    base: str
    quote: str
    side: Literal["buy", "sell"]
    size: Decimal
    cost: Decimal
    fee: Decimal


@dataclass(frozen=True, kw_only=True)
class RoundTripRequest:
    """All fills with leverage between two flat cuts, and all rows that belong to them.

    The order doesn't matter, because the ledger has the time of every fill. ``postings``
    holds the rows of ``LEVERAGE_TYPES`` only. ``decimals`` says how finely Kraken posts each
    asset. ``native_trade_times`` gives exact consolidated fill times as a second lower
    bound on the rollover schedule, leaving ledger event order intact.
    """

    trades: Sequence[LeveragedTrade]
    postings: Sequence[VenueLedgerEntryRecord]
    decimals: Mapping[str, int]
    native_trade_times: Mapping[str, Decimal] = field(default_factory=dict)


@dataclass(frozen=True)
class RoundTripResult:
    """What the fills and their conversions should have moved, or a reason for a refusal.

    ``agrees`` is False if a fee or a result is clearly different from its fill. The
    movements then show what the fills say, so that the difference stays visible. After a
    refusal it is False as well, and there are no movements.
    """

    reason: str | None
    agrees: bool
    movements: Mapping[str, Decimal]


@dataclass(frozen=True)
class _Rollover:
    """One ``rollover`` charge on a trade ID with any conversions at the same timestamp."""

    time: Decimal
    trade: LeveragedTrade
    charge: VenueLedgerEntryRecord
    conversion: tuple[VenueLedgerEntryRecord, ...]
    error: str | None = None


@dataclass(frozen=True)
class _TimedRefusal:
    """One timestamped refusal for stray non-fill or unmatched-refid postings."""

    time: Decimal
    phase: Literal["rollover", "fill"]
    sort_key: tuple[str, str, str]
    reason: str


@dataclass(frozen=True)
class _Event:
    """One fill with its ``margin`` row, its conversion, and any ``rollover`` charges."""

    time: Decimal
    trade: LeveragedTrade
    charge: VenueLedgerEntryRecord
    conversion: tuple[VenueLedgerEntryRecord, ...]
    input_index: int = 0
    rollovers: tuple[_Rollover, ...] = ()
    fill_group_error: str | None = None
    strays: tuple[_TimedRefusal, ...] = ()


@dataclass(frozen=True)
class _PreparedEvents:
    """Grouped fill events alongside any deferred unmatched-refid refusals."""

    events: list[_Event]
    extra_refusals: list[_TimedRefusal]
    has_rollovers: bool


type _ChargeItem = _Event | _Rollover


@dataclass(frozen=True)
class _ClosingBatch:
    """One same-time closing batch with prior opening price range and prior fill count."""

    events: tuple[_Event, ...]
    min_open_price: Fraction
    max_open_price: Fraction
    prior_fills: int


@dataclass
class _FifoOpeningBatch:
    """Track cumulative consumption of one group of simultaneous openings."""

    refids: tuple[str, ...]
    size: Fraction
    consumed: Fraction = Fraction(0)


@dataclass
class _FifoOpenings:
    """Track opening batches in FIFO order and index the live batches by trade reference."""

    batches: deque[_FifoOpeningBatch] = field(default_factory=deque)
    by_refid: dict[str, _FifoOpeningBatch] = field(default_factory=dict)

    def add(self, batch: Sequence[_Event]) -> None:
        """Keep same-time openings together because their individual order is unknown."""
        opening = _FifoOpeningBatch(
            tuple(event.trade.refid for event in batch),
            sum((Fraction(event.trade.size) for event in batch), Fraction(0)),
        )
        self.batches.append(opening)
        self.by_refid.update(dict.fromkeys(opening.refids, opening))

    def consume(self, closes: Sequence[_Event]) -> None:
        """Apply one closing batch without guessing an order among simultaneous openings."""
        size = sum((Fraction(event.trade.size) for event in closes), Fraction(0))
        while size > 0:
            _require(bool(self.batches), "margin_partial_close_unproven")
            batch = self.batches[0]
            available = batch.size - batch.consumed
            if size < available:
                batch.consumed += size
                return
            for refid in self.batches.popleft().refids:
                del self.by_refid[refid]
            size -= available

    def opening_refusal(self, trade: LeveragedTrade) -> str | None:
        """Check survival even when the charged opening was first in its own batch."""
        batch = self.by_refid.get(trade.refid)
        if batch is None:
            return "margin_rollover_unproven"
        if batch.consumed >= Fraction(trade.size):
            return "margin_fill_order_unproven"
        return None


@dataclass
class _Position:
    """One margin position tracked from its first opening fill until flat."""

    side: Literal["buy", "sell"]
    open_size: Decimal = Decimal(0)
    openings: list[_Event] = field(default_factory=list)
    closing_batches: list[_ClosingBatch] = field(default_factory=list)
    closing_count: int = 0
    min_open_price: Fraction | None = None
    max_open_price: Fraction | None = None
    fifo: _FifoOpenings | None = None

    @property
    def closings(self) -> tuple[_Event, ...]:
        """Return all closing events across batches in chronological canonical order."""
        return tuple(event for batch in self.closing_batches for event in batch.events)


@dataclass(frozen=True)
class _ScheduledRollover:
    """One rollover check with its opening proof captured before same-time closes."""

    owner: _Event
    index: int
    rollover: _Rollover
    opening_refusal: str | None


@dataclass(frozen=True)
class _ScheduledClosingBatch:
    """One chronologically scheduled closing batch bound check for a multi-fill position."""

    side: Literal["buy", "sell"]
    batch: _ClosingBatch
    reason: str


@dataclass(frozen=True)
class _TimelineStep:
    """One chronological settlement step, rollover charge, multi-fill position, or refusal."""

    sort_key: _StepKey
    event: _Event | None = None
    reported: Decimal = Decimal(0)
    doubt: Decimal = Decimal(0)
    refusal: str | None = None
    check_event: _Event | None = None
    check_batch: _ScheduledClosingBatch | None = None
    position: _Position | None = None
    rollover: _ScheduledRollover | None = None


@dataclass
class _Collection:
    """Collected closed positions alongside chronological singleton steps and refusals."""

    closed: list[_Position] = field(default_factory=list)
    steps: list[_TimelineStep] = field(default_factory=list)


@dataclass
class _Comparison:
    """Collect expected movements and findings that may affect the verdict."""

    movements: dict[str, Decimal] = field(default_factory=dict)
    findings: set[Literal["open", "different"]] = field(default_factory=set)

    def move(self, asset: str, amount: Decimal) -> None:
        """Accumulate the expected change for a raw asset code."""
        self.movements[asset] = self.movements.get(asset, Decimal(0)) + amount

    def rounded(self, reported: Decimal, posted: Decimal, unit: Decimal, doubt: Decimal) -> Decimal:
        """Round a reported amount like Kraken, and note whether the posted one is the same.

        The reported amount may be off by the doubt. If that explains the difference, the
        question stays open.
        """
        expected = reported.quantize(unit, rounding=ROUND_HALF_UP)
        if posted != expected:
            low = (reported - doubt).quantize(unit, rounding=ROUND_HALF_UP)
            high = (reported + doubt).quantize(unit, rounding=ROUND_HALF_UP)
            self.findings.add("open" if low <= posted <= high else "different")
        return expected


class _RefusedError(Exception):
    """A missing or unclear fact prevents comparing the round trips."""

    def __init__(self, reason: str, *, upfront: bool = False) -> None:
        """Store the refusal reason and whether it precedes chronological settlement."""
        super().__init__(reason)
        self.upfront = upfront


def _require(proven: bool, reason: str) -> None:
    """Refuse the comparison with a stable reason."""
    if not proven:
        raise _RefusedError(reason)


def _unit(asset: str, request: RoundTripRequest) -> Decimal:
    """Find the smallest posting unit of a raw asset."""
    _require(asset in request.decimals, "missing_posting_rule")
    scale = request.decimals[asset]
    _require(type(scale) is int and 0 <= scale <= 62, "invalid_posting_precision")
    return Decimal(1).scaleb(-scale)


def _try_decimal(text: str) -> Decimal | None:
    """Parse one bounded plain decimal text, returning None when malformed."""
    if isinstance(text, str) and len(text) <= 64 and _PLAIN_DECIMAL.fullmatch(text) is not None:
        return Decimal(text)
    return None


def _try_nonnegative_time(text: str) -> Decimal | None:
    """Parse one bounded nonnegative ledger timestamp, returning None when malformed."""
    if isinstance(text, str) and len(text) <= 64 and _PLAIN_NONNEGATIVE.fullmatch(text) is not None:
        return Decimal(text)
    return None


def _validate_rollover_times(postings: Sequence[VenueLedgerEntryRecord]) -> None:
    """Validate bounded timestamps on rollover requests before grouping or arithmetic."""
    rollover_refs = frozenset(row.refid for row in postings if row.ledger_type == "rollover")
    for row in postings:
        if _try_nonnegative_time(row.ledger_time_text) is None:
            is_rollover = row.ledger_type == "rollover" or (
                row.ledger_type == "collateralconversion" and row.refid in rollover_refs
            )
            raise _RefusedError("margin_rollover_unproven" if is_rollover else "invalid_decimal")


def _rollover_group(
    trade: LeveragedTrade,
    time: Decimal,
    group: Sequence[VenueLedgerEntryRecord],
) -> _Rollover:
    """Parse one non-fill timestamp group, recording malformed charges for timeline order."""
    rollovers = [row for row in group if row.ledger_type == "rollover"]
    if len(rollovers) != 1:
        return _Rollover(time, trade, group[0], (), "margin_rollover_unproven")
    charge = rollovers[0]
    conversion = tuple(row for row in group if row is not charge)
    charge_amount = _try_decimal(charge.amount_text)
    charge_fee = _try_decimal(charge.fee_text)
    all_numeric = all(
        _try_decimal(row.amount_text) is not None and _try_decimal(row.fee_text) is not None
        for row in conversion
    )
    if not (
        all(row.ledger_type == "collateralconversion" for row in conversion)
        and not any(row.subtype for row in group)
        and all_numeric
        and charge_amount == 0
        and charge_fee is not None
        and charge_fee > 0
    ):
        return _Rollover(time, trade, charge, conversion, "margin_rollover_unproven")
    return _Rollover(time, trade, charge, conversion)


def _posting_numbers_error(group: Sequence[VenueLedgerEntryRecord]) -> str | None:
    """Refuse malformed numbers or negative fees on the rollover timeline."""
    negative_fee = False
    for row in group:
        fee = _try_decimal(row.fee_text)
        if fee is None or _try_decimal(row.amount_text) is None:
            return "invalid_decimal"
        negative_fee |= fee < 0
    return "unsupported_fee" if negative_fee else None


def _fill_group_error(
    fill_group: Sequence[VenueLedgerEntryRecord],
    fill_others: Sequence[VenueLedgerEntryRecord],
    *,
    defer_fill_group: bool,
    has_other_times: bool,
) -> str | None:
    """Return the fill-group refusal reason for a trade with a single ``margin`` row."""
    if not (
        all(row.ledger_type == "collateralconversion" for row in fill_others)
        and not any(row.subtype for row in fill_group)
        and (defer_fill_group or not has_other_times)
    ):
        return "unsupported_posting"
    return _posting_numbers_error(fill_group) if defer_fill_group else None


def _stray_non_fill_reason(group: Sequence[VenueLedgerEntryRecord]) -> str:
    """Classify a non-fill timestamp group on a trade without a matching rollover."""
    if all(row.ledger_type == "collateralconversion" and not row.subtype for row in group):
        return _posting_numbers_error(group) or "unsupported_posting"
    return "unsupported_posting"


def _classify_non_margin_group(group: Sequence[VenueLedgerEntryRecord]) -> str:
    """Classify one non-margin timestamp group independently of other timestamps."""
    if all((row.ledger_type, row.subtype) == ("trade", "tradespot") for row in group):
        return "unattributed_trade_legs"
    return _stray_non_fill_reason(group)


def _rows_by_time(
    rows: Sequence[VenueLedgerEntryRecord],
) -> dict[Decimal, list[VenueLedgerEntryRecord]]:
    """Group a trade's ledger rows by exact decimal ledger timestamp."""
    by_time: dict[Decimal, list[VenueLedgerEntryRecord]] = {}
    for row in rows:
        by_time.setdefault(Decimal(row.ledger_time_text), []).append(row)
    return by_time


def _missing_margin_event(
    trade: LeveragedTrade,
    rows: list[VenueLedgerEntryRecord],
    input_index: int,
    *,
    defer_fill_group: bool,
) -> _Event:
    """Refuse a trade without a ``margin`` row, queuing each timestamp group separately."""
    if not defer_fill_group:
        reason = (
            "unattributed_trade_legs"
            if all((row.ledger_type, row.subtype) == ("trade", "tradespot") for row in rows)
            else "unsupported_posting"
        )
        raise _RefusedError(reason)
    by_time = _rows_by_time(rows)
    rollovers: list[_Rollover] = []
    non_roll: list[tuple[Decimal, list[VenueLedgerEntryRecord], str]] = []
    for time, group in sorted(by_time.items()):
        if any(row.ledger_type == "rollover" for row in group):
            rollovers.append(_Rollover(time, trade, group[0], (), "margin_rollover_unproven"))
        else:
            non_roll.append((time, group, _classify_non_margin_group(group)))
    if not non_roll:
        return _Event(
            min(by_time),
            trade,
            rows[0],
            (),
            input_index,
            tuple(rollovers),
            "margin_rollover_unproven",
        )
    first_time, first_group, first_reason = non_roll[0]
    strays = tuple(
        _TimedRefusal(time, "fill", (trade.base, trade.quote, trade.refid), reason)
        for time, _, reason in non_roll[1:]
    )
    return _Event(
        first_time,
        trade,
        first_group[0],
        (),
        input_index,
        tuple(rollovers),
        first_reason,
        strays,
    )


def _duplicate_margin_event(
    trade: LeveragedTrade,
    rows: list[VenueLedgerEntryRecord],
    charges: Sequence[VenueLedgerEntryRecord],
    input_index: int,
    *,
    defer_fill_group: bool,
) -> _Event:
    """Refuse duplicate ``margin`` rows while preserving earlier non-fill refusals."""
    if not defer_fill_group:
        raise _RefusedError("ambiguous_trade_legs")
    by_time = _rows_by_time(rows)
    margin_times = {Decimal(row.ledger_time_text) for row in charges}
    rollovers: list[_Rollover] = []
    strays: list[_TimedRefusal] = []
    for time, group in sorted(by_time.items()):
        if any(row.ledger_type == "rollover" for row in group):
            rollovers.append(_Rollover(time, trade, group[0], (), "margin_rollover_unproven"))
        elif time not in margin_times:
            strays.append(
                _TimedRefusal(
                    time,
                    "fill",
                    (trade.base, trade.quote, trade.refid),
                    _classify_non_margin_group(group),
                )
            )
    return _Event(
        min(margin_times),
        trade,
        charges[0],
        (),
        input_index,
        tuple(rollovers),
        "ambiguous_trade_legs",
        tuple(strays),
    )


def _event(
    trade: LeveragedTrade,
    rows: list[VenueLedgerEntryRecord],
    input_index: int,
    *,
    defer_fill_group: bool = False,
) -> _Event:
    """Group a fill's rows by time into its ``margin`` event and any ``rollover`` charges."""
    charges = [row for row in rows if row.ledger_type == "margin"]
    has_rollover = any(row.ledger_type == "rollover" for row in rows)
    if len(charges) > 1:
        return _duplicate_margin_event(
            trade, rows, charges, input_index, defer_fill_group=defer_fill_group
        )
    if not charges:
        return _missing_margin_event(trade, rows, input_index, defer_fill_group=defer_fill_group)
    charge = charges[0]
    by_time = _rows_by_time(rows)
    fill_time = Decimal(charge.ledger_time_text)
    fill_group = by_time.pop(fill_time)
    fill_others = tuple(row for row in fill_group if row is not charge)
    group_error = _fill_group_error(
        fill_group, fill_others, defer_fill_group=defer_fill_group, has_other_times=bool(by_time)
    )
    if not defer_fill_group and group_error is not None:
        raise _RefusedError(group_error)
    rollovers_list: list[_Rollover] = []
    strays_list: list[_TimedRefusal] = []
    if any(row.ledger_type == "rollover" for row in fill_others):
        rollovers_list.append(_Rollover(fill_time, trade, charge, (), "margin_rollover_unproven"))
    if defer_fill_group:
        for time, group in sorted(by_time.items()):
            if has_rollover and any(
                row.ledger_type in ("rollover", "collateralconversion") for row in group
            ):
                rollovers_list.append(_rollover_group(trade, time, group))
            else:
                strays_list.append(
                    _TimedRefusal(
                        time,
                        "fill",
                        (trade.base, trade.quote, trade.refid),
                        _stray_non_fill_reason(group),
                    )
                )
    return _Event(
        fill_time,
        trade,
        charge,
        fill_others,
        input_index,
        tuple(rollovers_list),
        group_error,
        tuple(strays_list),
    )


def _event_group_key(
    trade: LeveragedTrade, trade_rows: Sequence[VenueLedgerEntryRecord]
) -> tuple[Decimal, str, str] | None:
    """Return ``(time, base, quote)`` when a trade's rows identify one ledger timestamp."""
    margin_times = {
        Decimal(row.ledger_time_text) for row in trade_rows if row.ledger_type == "margin"
    }
    times = margin_times or {Decimal(row.ledger_time_text) for row in trade_rows}
    if len(times) != 1:
        return None
    return (next(iter(times)), trade.base, trade.quote)


def _ordered_trades_for_events(
    request: RoundTripRequest, rows: Mapping[str, list[VenueLedgerEntryRecord]]
) -> list[tuple[int, LeveragedTrade]]:
    """Order singletons in request order, then multi-fill groups canonically."""
    buckets: dict[tuple[Decimal, str, str], list[tuple[int, LeveragedTrade]]] = {}
    singletons: list[tuple[int, LeveragedTrade]] = []
    for idx, trade in enumerate(request.trades):
        key = _event_group_key(trade, rows[trade.refid])
        if key is None:
            singletons.append((idx, trade))
        else:
            buckets.setdefault(key, []).append((idx, trade))
    multi_groups: list[tuple[tuple[Decimal, str, str], list[tuple[int, LeveragedTrade]]]] = []
    for key, items in buckets.items():
        if len(items) == 1:
            singletons.append(items[0])
        else:
            multi_groups.append((key, sorted(items, key=lambda item: item[1].refid)))
    singletons.sort(key=lambda item: item[0])
    multi_groups.sort(key=lambda item: item[0])
    ordered = list(singletons)
    for _, items in multi_groups:
        ordered.extend(items)
    return ordered


def _unmatched_refusals(
    rows: Mapping[str, list[VenueLedgerEntryRecord]],
    extra_refs: Iterable[str],
) -> list[_TimedRefusal]:
    """Queue unmatched-refid ledger rows at their exact timestamp and phase."""
    refusals: list[_TimedRefusal] = []
    for refid in sorted(extra_refs):
        for time, group in sorted(_rows_by_time(rows[refid]).items()):
            if any(row.ledger_type == "rollover" for row in group):
                refusals.append(
                    _TimedRefusal(time, "rollover", ("", "", refid), "margin_rollover_unproven")
                )
            else:
                reason = _posting_numbers_error(group) or "unattributed_trade_legs"
                refusals.append(_TimedRefusal(time, "fill", ("", "", refid), reason))
    return refusals


def _events(request: RoundTripRequest) -> _PreparedEvents:
    """Put every fill beside its rows, canonicalizing known same-time market batches."""
    rows: dict[str, list[VenueLedgerEntryRecord]] = {}
    for row in request.postings:
        rows.setdefault(row.refid, []).append(row)
    trades = {trade.refid: trade for trade in request.trades}
    _require(len(trades) == len(request.trades), "ambiguous_trade_legs")
    _require(not (trades.keys() - rows.keys()), "unattributed_trade_legs")
    has_rollovers = any(row.ledger_type == "rollover" for row in request.postings)
    if has_rollovers:
        _validate_rollover_times(request.postings)
    extra_refs = rows.keys() - trades.keys()
    if extra_refs and not has_rollovers:
        raise _RefusedError("unattributed_trade_legs")
    extra_refusals = _unmatched_refusals(rows, extra_refs) if extra_refs else []
    events = [
        _event(trade, rows[trade.refid], idx, defer_fill_group=has_rollovers)
        for idx, trade in _ordered_trades_for_events(request, rows)
    ]
    return _PreparedEvents(events, extra_refusals, has_rollovers)


def _decimal_scale(value: Decimal) -> int:
    """Return the non-negative decimal digit count needed to scale ``value`` to an integer."""
    exponent = value.as_tuple().exponent
    assert isinstance(exponent, int)
    return max(0, -exponent)


def _order_group_pairs(pairs: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    """Place GCD-breaking ``(value, multiplicity)`` groups first, then largest first."""
    base = sorted(pairs, reverse=True)
    count = len(base)
    prefix = [0] * (count + 1)
    for idx, (value, _) in enumerate(base):
        prefix[idx + 1] = math.gcd(prefix[idx], value)
    suffix = [0] * (count + 1)
    for idx in range(count - 1, -1, -1):
        suffix[idx] = math.gcd(suffix[idx + 1], base[idx][0])
    ranked = [
        (-math.gcd(prefix[idx], suffix[idx + 1]), -value, value, mult)
        for idx, (value, mult) in enumerate(base)
    ]
    ranked.sort()
    return [(value, mult) for _, _, value, mult in ranked]


def _order_subset_groups(values: Sequence[int]) -> list[tuple[int, int]]:
    """Group equal integer sizes and place GCD-breaking values first, then largest first."""
    return _order_group_pairs(list(Counter(values).items()))


def _count_bounds(groups: Sequence[tuple[int, int]], target: int) -> tuple[int, int]:
    """Return ``(min_count, max_count)`` of elements that could possibly sum to ``target``."""
    descending = sorted(groups, reverse=True)
    min_count, remaining = 0, target
    for value, mult in descending:
        if remaining > 0:
            take = min(mult, (remaining + value - 1) // value)
            min_count += take
            remaining -= take * value
    max_count, remaining = 0, target
    for value, mult in reversed(descending):
        take = min(mult, remaining // value)
        max_count += take
        remaining -= take * value
    return min_count, max_count


def _reachable_mod(
    groups: Sequence[tuple[int, int]],
    target: int,
    mod: int,
    count_bounds: tuple[int, int] | None = None,
) -> bool:
    """Return True if ``target`` may be reachable modulo ``mod`` (affine-shifted residues)."""
    counts: dict[int, int] = {}
    for value, mult in groups:
        rem = value % mod
        counts[rem] = counts.get(rem, 0) + mult
    base = max(counts, key=counts.__getitem__)
    low, high = (0, sum(mult for _, mult in groups)) if count_bounds is None else count_bounds
    goals = {(target - count * base) % mod for count in range(low, high + 1)}
    if 0 in goals:
        return True
    residues = {0}
    for value, mult in groups:
        shift = (value - base) % mod
        if shift == 0:
            continue
        for _ in range(min(mult, mod - 1)):
            updated = residues | {(item + shift) % mod for item in residues}
            if updated & goals:
                return True
            if len(updated) == len(residues):
                break
            if len(updated) > _MAX_MOD_RESIDUES:
                return True
            residues = updated
    return False


def _subset_suffixes(groups: Sequence[tuple[int, int]]) -> tuple[list[int], list[int]]:
    """Compute suffix sums and suffix GCDs for ordered ``(value, count)`` groups."""
    count = len(groups)
    suffix_sum = [0] * (count + 1)
    suffix_gcd = [0] * (count + 1)
    for idx in range(count - 1, -1, -1):
        value, mult = groups[idx]
        suffix_sum[idx] = suffix_sum[idx + 1] + value * mult
        suffix_gcd[idx] = math.gcd(suffix_gcd[idx + 1], value)
    return suffix_sum, suffix_gcd


def _dynamic_moduli(groups: Sequence[tuple[int, int]]) -> tuple[int, ...]:
    """Collect fixed prime-power moduli plus adjacent value and difference GCD moduli."""
    moduli: list[int] = list(_MODULAR_PRECHECKS)
    seen = set(moduli)
    ordered = sorted((value for value, _ in groups), reverse=True)
    diffs = [ordered[idx] - ordered[idx + 1] for idx in range(len(ordered) - 1)]
    candidates = [
        *[math.gcd(ordered[idx], ordered[idx + 1]) for idx in range(len(ordered) - 1)],
        *diffs,
        *[math.gcd(diffs[idx], diffs[idx + 1]) for idx in range(len(diffs) - 1)],
    ]
    for divisor in candidates:
        if divisor > 1 and divisor not in seen:
            seen.add(divisor)
            moduli.append(divisor)
    return tuple(moduli)


def _passes_modular_checks(
    groups: Sequence[tuple[int, int]], target: int, bounds: tuple[int, int]
) -> bool:
    """Return True iff ``target`` passes cardinality and fixed/dynamic modular checks."""
    if bounds[0] > bounds[1]:
        return False
    return all(_reachable_mod(groups, target, mod, bounds) for mod in _dynamic_moduli(groups))


def _affine_reduce(
    groups: Sequence[tuple[int, int]], target: int, bounds: tuple[int, int]
) -> _SubsetStatus | tuple[list[tuple[int, int]], int] | None:
    """Reduce fixed-cardinality affine-shifted groups by subtracting the minimum value."""
    if bounds[0] != bounds[1]:
        return None
    count = bounds[0]
    base, base_mult = min(groups)
    shifted_target = target - count * base
    if shifted_target == 0:
        return "found"
    positive = [
        (value - base, mult) for value, mult in groups if 0 < value - base <= shifted_target
    ]
    if not positive or sum(value * mult for value, mult in positive) < shifted_target:
        return "absent"
    if base_mult >= count and _count_bounds(positive, shifted_target)[1] <= count:
        divisor = math.gcd(*(value for value, _ in positive))
        if shifted_target % divisor != 0:
            return "absent"
        return [(value // divisor, mult) for value, mult in positive], shifted_target // divisor
    return None


def _split_mitm_groups(
    groups: Sequence[tuple[int, int]],
) -> tuple[list[tuple[int, int]], list[tuple[int, int]]]:
    """Partition grouped sizes into two balanced halves by state-space multiplicity."""
    left: list[tuple[int, int]] = []
    right: list[tuple[int, int]] = []
    left_cost, right_cost = 1, 1
    for value, mult in sorted(groups, key=lambda item: (-item[1], -item[0])):
        if left_cost <= right_cost:
            left.append((value, mult))
            left_cost *= mult + 1
        else:
            right.append((value, mult))
            right_cost *= mult + 1
    return left, right


def _expand_half_sums(
    groups: Sequence[tuple[int, int]], target: int, limit: int, work_limit: int
) -> tuple[set[int], int] | None:
    """Enumerate reachable subset sums ``<= target`` within sum and candidate-work budgets."""
    sums = {0}
    work = 0
    for value, mult in groups:
        if value > target:
            continue
        next_sums = set(sums)
        for take in range(1, mult + 1):
            delta = value * take
            if delta > target:
                break
            for base in sums:
                work += 1
                if work > work_limit:
                    return None
                total = base + delta
                if total <= target:
                    next_sums.add(total)
                    if len(next_sums) > limit:
                        return None
        sums = next_sums
    return sums, work


def _meet_in_the_middle(
    groups: Sequence[tuple[int, int]], target: int, half_limit: int, work_limit: int
) -> _SubsetStatus | None:
    """Decide grouped subset sum via meet-in-the-middle within sum and work budgets."""
    left, right = _split_mitm_groups(groups)
    left_res = _expand_half_sums(left, target, half_limit, work_limit)
    if left_res is None:
        return None
    left_sums, used = left_res
    right_res = _expand_half_sums(right, target, half_limit, work_limit - used)
    if right_res is None:
        return None
    right_sums, right_used = right_res
    probe_sums, lookup_sums = (
        (left_sums, right_sums) if len(left_sums) <= len(right_sums) else (right_sums, left_sums)
    )
    remaining = work_limit - used - right_used
    for item in probe_sums:
        remaining -= 1
        if remaining < 0:
            return None
        if (target - item) in lookup_sums:
            return "found"
    return "absent"


def _next_subset_frame(
    idx: int,
    remaining: int,
    groups: Sequence[tuple[int, int]],
    suffixes: tuple[list[int], list[int]],
) -> tuple[int, int, int, int] | None:
    """Build the iterative search frame for ``(idx, remaining)`` if still feasible."""
    suffix_sum, suffix_gcd = suffixes
    if remaining > suffix_sum[idx] or remaining % suffix_gcd[idx] != 0:
        return None
    value, mult = groups[idx]
    low = max(0, (remaining - suffix_sum[idx + 1] + value - 1) // value)
    high = min(mult, remaining // value)
    return (idx, remaining, high, low)


def _dfs_subset_search(
    groups: Sequence[tuple[int, int]],
    target: int,
    *,
    memo_limit: int,
    step_limit: int,
) -> _SubsetStatus:
    """Run bounded iterative pruned DFS after modular, affine, and MITM checks."""
    suffixes = _subset_suffixes(groups)
    dead: set[tuple[int, int]] = set()
    initial = _next_subset_frame(0, target, groups, suffixes)
    assert initial is not None
    stack = [initial]
    steps = 0
    while stack:
        steps += 1
        if steps > step_limit:
            return "exhausted"
        idx, remaining, take, low = stack[-1]
        if take < low:
            stack.pop()
            if len(dead) < memo_limit:
                dead.add((idx, remaining))
            continue
        stack[-1] = (idx, remaining, take - 1, low)
        next_rem = remaining - take * groups[idx][0]
        if next_rem == 0:
            return "found"
        if (idx + 1, next_rem) in dead:
            continue
        frame = _next_subset_frame(idx + 1, next_rem, groups, suffixes)
        if frame is not None:
            stack.append(frame)
    return "absent"


def _subset_search(
    values: Sequence[int],
    target: int,
    *,
    memo_limit: int = _SUBSET_MEMO_LIMIT,
    step_limit: int = _SUBSET_STEP_LIMIT,
    mitm_limit: int = _MITM_HALF_LIMIT,
) -> _SubsetStatus:
    """Classify whether a subset sums to ``target`` (distinguishing step-cap exhaustion)."""
    groups = _order_subset_groups(values)
    bounds = _count_bounds(groups, target)
    if not _passes_modular_checks(groups, target, bounds):
        return "absent"
    reduced = _affine_reduce(groups, target, bounds)
    if isinstance(reduced, str):
        return reduced
    if reduced is not None:
        groups, target = _order_group_pairs(reduced[0]), reduced[1]
    mitm = _meet_in_the_middle(groups, target, mitm_limit, step_limit)
    if mitm is not None:
        return mitm
    return _dfs_subset_search(groups, target, memo_limit=memo_limit, step_limit=step_limit)


def _subset_reaches_target(sizes: Sequence[Decimal], target: Decimal) -> _SubsetStatus:
    """Classify whether some non-empty subset of ``sizes`` sums exactly to ``target``."""
    relevant = [size for size in sizes if size <= target]
    if not relevant or sum(relevant, Decimal(0)) < target:
        return "absent"
    scale = max(_decimal_scale(value) for value in (*relevant, target))
    scaled = [int(value.scaleb(scale)) for value in relevant]
    scaled_target = int(target.scaleb(scale))
    divisor = math.gcd(*scaled)
    if scaled_target % divisor != 0:
        return "absent"
    reduced = [value // divisor for value in scaled]
    reduced_target = scaled_target // divisor
    if reduced_target <= _BITSET_TARGET_LIMIT:
        bits = 1
        mask = (1 << (reduced_target + 1)) - 1
        for value in reduced:
            bits |= (bits << value) & mask
        return "found" if (bits >> reduced_target) & 1 else "absent"
    return _subset_search(
        reduced,
        reduced_target,
        step_limit=_SUBSET_STEP_LIMIT,
        mitm_limit=_MITM_HALF_LIMIT,
    )


def _apply_opening_batch(
    position: _Position | None, side: Literal["buy", "sell"], batch: Sequence[_Event]
) -> _Position:
    """Add same-side opening fills to a new or open position regardless of storage order."""
    current = _Position(side=side) if position is None else position
    if current.fifo is not None:
        current.fifo.add(batch)
    for event in batch:
        price = Fraction(event.trade.cost) / Fraction(event.trade.size)
        current.open_size += event.trade.size
        current.openings.append(event)
        if current.min_open_price is None or price < current.min_open_price:
            current.min_open_price = price
        if current.max_open_price is None or price > current.max_open_price:
            current.max_open_price = price
    return current


def _apply_closing_batch(
    position: _Position, batch: Sequence[_Event], closed: list[_Position]
) -> _Position | None:
    """Apply same-time closing fills to an open position, refusing over-close or ambiguity."""
    batch_size = sum((event.trade.size for event in batch), Decimal(0))
    if batch_size > position.open_size:
        if len(batch) > 1:
            status = _subset_reaches_target(
                [event.trade.size for event in batch], position.open_size
            )
            if status == "found":
                raise _RefusedError("margin_fill_order_unproven", upfront=True)
            if status == "exhausted":
                raise _RefusedError("margin_fill_order_unproven", upfront=False)
        raise _RefusedError("margin_partial_close_unproven")
    if position.fifo is not None:
        position.fifo.consume(batch)
    assert position.min_open_price is not None and position.max_open_price is not None
    prior_fills = len(position.openings) + position.closing_count
    position.closing_batches.append(
        _ClosingBatch(tuple(batch), position.min_open_price, position.max_open_price, prior_fills)
    )
    position.closing_count += len(batch)
    position.open_size -= batch_size
    if position.open_size == 0:
        closed.append(position)
        return None
    return position


def _singleton_key(event: _Event, *, canonical: bool = False) -> _StepKey:
    """Return the chronological sort key for one singleton event."""
    if canonical:
        return (0, event.time, 0, 0, event.trade.base, event.trade.quote, event.trade.refid)
    return (0, event.time, 0, event.input_index, "", "", "")


def _batch_refusal_key(batch: Sequence[_Event]) -> _StepKey:
    """Return a storage-order-independent sort key for a multi-fill batch refusal."""
    lead = batch[0]
    return (0, lead.time, 1, 0, lead.trade.base, lead.trade.quote, lead.trade.refid)


def _event_canonical_key(event: _Event) -> _StepKey:
    """Return a storage-order-independent sort key for one multi-fill event."""
    return (0, event.time, 1, 0, event.trade.base, event.trade.quote, event.trade.refid)


def _multi_position_key(position: _Position) -> _StepKey:
    """Return a storage-order-independent completion key for one closed multi-fill position."""
    last_close = position.closing_batches[-1].events[0]
    lead = position.openings[0]
    return (0, last_close.time, 1, 0, lead.trade.base, lead.trade.quote, lead.trade.refid)


def _record_closing_batch_checks(
    position: _Position, steps: list[_TimelineStep], reason: str
) -> None:
    """Schedule each collected price bound after the fill checks at its timestamp."""
    for batch in position.closing_batches:
        lead = batch.events[0]
        steps.append(
            _TimelineStep(
                (0, lead.time, 2, 0, lead.trade.base, lead.trade.quote, lead.trade.refid),
                check_batch=_ScheduledClosingBatch(position.side, batch, reason),
            )
        )


def _record_prior_events(
    position: _Position,
    steps: list[_TimelineStep],
    *,
    include_closings: bool,
    canonical: bool = False,
) -> None:
    """Enqueue prior opening/closing checks so earlier settlement precedes a later refusal."""
    if canonical and include_closings:
        _record_closing_batch_checks(position, steps, "margin_partial_close_unproven")
    if len(position.openings) == 1 and position.closing_count <= 1:
        opening = position.openings[0]
        steps.append(_TimelineStep(_singleton_key(opening, canonical=canonical), opening))
        if include_closings:
            for closing in position.closings:
                steps.append(_TimelineStep(_event_canonical_key(closing), check_event=closing))
        return
    for event in (*position.openings, *position.closings):
        steps.append(_TimelineStep(_event_canonical_key(event), check_event=event))


def _record_batch_refusal(
    result: _Collection,
    position: _Position,
    batch: Sequence[_Event],
    reason: str,
    *,
    canonical: bool = False,
) -> None:
    """Record a chronological batch refusal after any prior events preceding it."""
    _record_prior_events(position, result.steps, include_closings=True, canonical=canonical)
    singleton_close = (
        batch[0]
        if len(position.openings) == 1 and not position.closing_batches and len(batch) == 1
        else None
    )
    sort_key = (
        _singleton_key(singleton_close, canonical=canonical)
        if singleton_close is not None
        else _batch_refusal_key(batch)
    )
    result.steps.append(_TimelineStep(sort_key, singleton_close, refusal=reason))


def _record_open_position(
    position: _Position, result: _Collection, *, canonical: bool = False
) -> None:
    """Record an unclosed position refusal after any prior events preceding it."""
    if len(position.openings) == 1 and position.closing_count == 1:
        _record_prior_events(position, result.steps, include_closings=False, canonical=canonical)
        closing = position.closing_batches[0].events[0]
        result.steps.append(
            _TimelineStep(
                _singleton_key(closing, canonical=canonical),
                closing,
                refusal="margin_partial_close_unproven",
            )
        )
    else:
        _record_prior_events(position, result.steps, include_closings=True, canonical=canonical)
        result.steps.append(
            _TimelineStep((1, Decimal(0), 0, 0, "", "", ""), refusal="margin_position_open")
        )


def _collect_market_positions(
    timed_batches: Mapping[Decimal, list[_Event]], result: _Collection
) -> None:
    """Walk one market's timed batches, recording closed positions and deferred refusals."""
    position: _Position | None = None
    for _, raw_batch in sorted(timed_batches.items()):
        batch = sorted(raw_batch, key=lambda event: event.trade.refid)
        side = batch[0].trade.side
        if position is None or side == position.side:
            position = _apply_opening_batch(position, side, batch)
            continue
        active = position
        try:
            position = _apply_closing_batch(active, batch, result.closed)
        except _RefusedError as exc:
            if exc.upfront:
                raise
            _record_batch_refusal(result, active, batch, str(exc))
            return
    if position is not None:
        _record_open_position(position, result)


def _settle_rollover_step(
    scheduled: _ScheduledRollover,
    request: RoundTripRequest,
    comparison: _Comparison,
) -> None:
    """Validate and book one chronologically scheduled rollover charge."""
    owner, index, rollover = scheduled.owner, scheduled.index, scheduled.rollover
    if rollover.error is not None:
        raise _RefusedError(rollover.error)
    if scheduled.opening_refusal is not None:
        raise _RefusedError(scheduled.opening_refusal)
    _require(
        rollover.charge.asset in _CHARGED_IN.get(owner.trade.quote, ()),
        "margin_rollover_unproven",
    )
    native_time = request.native_trade_times.get(owner.trade.refid, owner.time)
    _require(native_time.is_finite() and native_time >= 0, "margin_rollover_unproven")
    latest_opening = rollover.time - index * _ROLLOVER_INTERVAL
    _require(max(owner.time, native_time) <= latest_opening, "margin_rollover_unproven")
    unit = _unit(rollover.charge.asset, request)
    fee = Decimal(rollover.charge.fee_text)
    max_fee = owner.trade.cost * _ROLLOVER_RATE_LIMIT + unit
    _require(fee <= max_fee and fee % unit == 0, "margin_rollover_unproven")
    comparison.move(rollover.charge.asset, -fee)
    _convert_rollover(rollover, request, comparison)


def _queue_timed_rollovers(
    moment: Decimal,
    rollovers: Sequence[tuple[_Event, int, _Rollover]],
    open_positions: Mapping[tuple[str, str], _Position],
    request: RoundTripRequest,
    steps: list[_TimelineStep],
) -> bool:
    """Queue charges before same-time fills, including closes that consume their openings."""
    ordered = sorted(
        rollovers,
        key=lambda item: (item[0].trade.base, item[0].trade.quote, item[0].trade.refid, item[1]),
    )
    failed = False
    for owner, index, rollover in ordered:
        position = open_positions.get((owner.trade.base, owner.trade.quote))
        fifo = position.fifo if position is not None else None
        scheduled = _ScheduledRollover(
            owner,
            index,
            rollover,
            fifo.opening_refusal(owner.trade) if fifo is not None else "margin_rollover_unproven",
        )
        sort_key: _StepKey = (
            0,
            moment,
            -1,
            index,
            owner.trade.base,
            owner.trade.quote,
            owner.trade.refid,
        )
        steps.append(_TimelineStep(sort_key, rollover=scheduled))
        try:
            _settle_rollover_step(scheduled, request, _Comparison())
        except _RefusedError:
            failed = True
    return failed


def _apply_market_batch(
    market: tuple[str, str],
    raw_batch: Sequence[_Event],
    open_positions: dict[tuple[str, str], _Position],
    result: _Collection,
) -> None:
    """Apply one market's same-time fill batch to its open position."""
    batch = sorted(raw_batch, key=lambda event: event.trade.refid)
    for event in batch:
        if event.fill_group_error is not None:
            result.steps.append(
                _TimelineStep(
                    _singleton_key(event, canonical=True),
                    refusal=event.fill_group_error,
                )
            )
            return
    sides = {event.trade.side for event in batch}
    if len(sides) != 1:
        active = open_positions.pop(market, None)
        if active is not None:
            _record_batch_refusal(
                result, active, batch, "margin_fill_order_unproven", canonical=True
            )
        else:
            result.steps.append(
                _TimelineStep(_batch_refusal_key(batch), refusal="margin_fill_order_unproven")
            )
        return
    side = sides.pop()
    position = open_positions.get(market)
    if position is None or side == position.side:
        active = _Position(side=side, fifo=_FifoOpenings()) if position is None else position
        open_positions[market] = _apply_opening_batch(active, side, batch)
        return
    try:
        remaining = _apply_closing_batch(position, batch, result.closed)
    except _RefusedError as exc:
        _record_batch_refusal(result, position, batch, str(exc), canonical=True)
        open_positions.pop(market)
        return
    if remaining is None:
        open_positions.pop(market)
    else:
        open_positions[market] = remaining


def _collect_fill_only(events: Sequence[_Event]) -> _Collection:
    """Walk fill-only requests identically to #1306 (preserving #1290 precedence)."""
    by_market: dict[tuple[str, str], dict[Decimal, list[_Event]]] = {}
    for event in events:
        market = (event.trade.base, event.trade.quote)
        by_market.setdefault(market, {}).setdefault(event.time, []).append(event)
    for _, timed_batches in sorted(by_market.items()):
        for _, raw_batch in sorted(timed_batches.items()):
            _require(
                len({event.trade.side for event in raw_batch}) == 1,
                "margin_fill_order_unproven",
            )
    result = _Collection()
    for _, timed_batches in sorted(by_market.items()):
        _collect_market_positions(timed_batches, result)
    return result


def _index_rollover_timeline(
    prepared: _PreparedEvents,
) -> tuple[
    dict[Decimal, dict[tuple[str, str], list[_Event]]],
    dict[Decimal, list[tuple[_Event, int, _Rollover]]],
    dict[Decimal, list[_TimedRefusal]],
    dict[Decimal, list[_TimedRefusal]],
]:
    """Index fills, rollovers, and deferred stray refusals by exact decimal timestamp."""
    fills_by_time: dict[Decimal, dict[tuple[str, str], list[_Event]]] = {}
    rollovers_by_time: dict[Decimal, list[tuple[_Event, int, _Rollover]]] = {}
    rollover_refusals: dict[Decimal, list[_TimedRefusal]] = {}
    fill_refusals: dict[Decimal, list[_TimedRefusal]] = {}
    for event in prepared.events:
        market = (event.trade.base, event.trade.quote)
        fills_by_time.setdefault(event.time, {}).setdefault(market, []).append(event)
        for index, rollover in enumerate(event.rollovers, start=1):
            rollovers_by_time.setdefault(rollover.time, []).append((event, index, rollover))
        for stray in event.strays:
            fill_refusals.setdefault(stray.time, []).append(stray)
    for extra in prepared.extra_refusals:
        target = rollover_refusals if extra.phase == "rollover" else fill_refusals
        target.setdefault(extra.time, []).append(extra)
    return fills_by_time, rollovers_by_time, rollover_refusals, fill_refusals


def _queue_rollover_refusals(refusals: Sequence[_TimedRefusal], steps: list[_TimelineStep]) -> None:
    """Queue unmatched-refid rollover refusals ahead of same-time fill events."""
    for extra in sorted(refusals, key=lambda item: item.sort_key):
        steps.append(_TimelineStep((0, extra.time, -1, 0, *extra.sort_key), refusal=extra.reason))


def _collect_with_rollovers(prepared: _PreparedEvents, request: RoundTripRequest) -> _Collection:
    """Walk requests with rollovers on one global timeline, queuing charges ahead of fills."""
    fills_by_time, rollovers_by_time, rollover_refusals, fill_refusals = _index_rollover_timeline(
        prepared
    )
    open_positions: dict[tuple[str, str], _Position] = {}
    result = _Collection()
    stopped_early = False
    moments = sorted({*fills_by_time, *rollovers_by_time, *rollover_refusals, *fill_refusals})
    for moment in moments:
        charge_failed = False
        if moment in rollovers_by_time:
            charge_failed = _queue_timed_rollovers(
                moment, rollovers_by_time[moment], open_positions, request, result.steps
            )
        if moment in rollover_refusals:
            _queue_rollover_refusals(rollover_refusals[moment], result.steps)
            charge_failed = True
        if charge_failed:
            stopped_early = True
            break
        for market, raw_batch in sorted(fills_by_time.get(moment, {}).items()):
            _apply_market_batch(market, raw_batch, open_positions, result)
        for stray in sorted(fill_refusals.get(moment, ()), key=lambda item: item.sort_key):
            result.steps.append(
                _TimelineStep((0, stray.time, 2, 0, *stray.sort_key), refusal=stray.reason)
            )
        if any(step.refusal is not None for step in result.steps):
            stopped_early = True
            break
    for _, position in sorted(open_positions.items()):
        if stopped_early:
            _record_prior_events(position, result.steps, include_closings=True, canonical=True)
        else:
            _record_open_position(position, result, canonical=True)
    return result


def _collect_positions(prepared: _PreparedEvents, request: RoundTripRequest) -> _Collection:
    """Collect closed positions, preserving #1306 behavior when no rollovers exist."""
    if prepared.has_rollovers:
        result = _collect_with_rollovers(prepared, request)
    else:
        result = _collect_fill_only(prepared.events)
    result.closed.sort(
        key=lambda item: (
            item.openings[0].time,
            item.openings[0].trade.base,
            item.openings[0].trade.quote,
            item.openings[0].trade.refid,
        )
    )
    return result


def _single_result(opening: LeveragedTrade, closing: LeveragedTrade) -> Decimal:
    """Take the cost of the purchase from the cost of the sale."""
    if closing.side == "sell":
        return closing.cost - opening.cost
    return opening.cost - closing.cost


def _require_result_asset(event: _Event) -> None:
    """Verify the margin row is booked in an asset proven for its quote currency."""
    _require(
        event.charge.asset in _CHARGED_IN.get(event.trade.quote, ()),
        "unsupported_result_asset",
    )


def _check_fee_and_convert(
    event: _Event,
    request: RoundTripRequest,
    comparison: _Comparison,
    *,
    canonical_order: bool = False,
    enforce_grid: bool = False,
) -> None:
    """Check one fill's posted fee, record its movement, and validate its conversion."""
    trade, charge = event.trade, event.charge
    unit = _unit(charge.asset, request)
    if enforce_grid:
        _require(Decimal(charge.amount_text) % unit == 0, "posting_scale_mismatch")
    expected_fee = comparison.rounded(trade.fee, Decimal(charge.fee_text), unit, _REPORT_UNIT)
    comparison.move(charge.asset, -expected_fee)
    _convert(
        event,
        request,
        comparison,
        canonical_order=canonical_order,
        enforce_grid=enforce_grid,
    )


def _settle_single_event(
    step: _TimelineStep,
    request: RoundTripRequest,
    comparison: _Comparison,
    *,
    canonical_order: bool = False,
    enforce_grid: bool = False,
) -> None:
    """Apply exact #1290 per-event validation and movement booking."""
    assert step.event is not None
    _require_result_asset(step.event)
    charge = step.event.charge
    expected = comparison.rounded(
        step.reported, Decimal(charge.amount_text), _unit(charge.asset, request), step.doubt
    )
    comparison.move(charge.asset, expected)
    _check_fee_and_convert(
        step.event,
        request,
        comparison,
        canonical_order=canonical_order,
        enforce_grid=enforce_grid,
    )


def _check_closing_batch_bounds(
    side: Literal["buy", "sell"],
    batch: _ClosingBatch,
    request: RoundTripRequest,
    reason: str,
) -> None:
    """Check exact per-fill rational opening-price bounds for one closing batch."""
    excesses: list[Fraction] = []
    for event in batch.events:
        trade, charge = event.trade, event.charge
        trade_cost, trade_size = Fraction(trade.cost), Fraction(trade.size)
        if side == "buy":
            low = trade_cost - batch.max_open_price * trade_size
            high = trade_cost - batch.min_open_price * trade_size
        else:
            low = batch.min_open_price * trade_size - trade_cost
            high = batch.max_open_price * trade_size - trade_cost
        half_unit = Fraction(_unit(charge.asset, request)) / 2
        posted = Fraction(Decimal(charge.amount_text))
        excesses.append(max(Fraction(0), (low - half_unit) - posted, posted - (high + half_unit)))
    excesses.sort()
    for offset, excess in enumerate(excesses, start=1):
        _require(excess <= Fraction(_REPORT_UNIT) * (batch.prior_fills + offset), reason)


def _check_closing_sum_bounds(position: _Position, request: RoundTripRequest, reason: str) -> None:
    """Check total result sum and zero opening amounts for a multi-fill position."""
    closings = position.closings
    open_cost = sum((event.trade.cost for event in position.openings), Decimal(0))
    close_cost = sum((event.trade.cost for event in closings), Decimal(0))
    total_expected = close_cost - open_cost if position.side == "buy" else open_cost - close_cost
    total_posted = sum(
        (Decimal(event.charge.amount_text) for event in (*position.openings, *closings)),
        Decimal(0),
    )
    sum_allowance = sum((_unit(event.charge.asset, request) / 2 for event in closings), Decimal(0))
    _require(abs(total_posted - total_expected) <= sum_allowance, reason)
    _require(all(Decimal(event.charge.amount_text) == 0 for event in position.openings), reason)


def _check_closing_bounds(position: _Position, request: RoundTripRequest, reason: str) -> None:
    """Check sum and exact per-fill rational opening-price bounds for a multi-fill position."""
    _check_closing_sum_bounds(position, request, reason)
    for batch in position.closing_batches:
        _check_closing_batch_bounds(position.side, batch, request, reason)


def _settle_multi_position(
    position: _Position,
    request: RoundTripRequest,
    comparison: _Comparison,
    *,
    fees_checked: bool = False,
) -> None:
    """Check asset support, result bounds, fees, and conversions for a multi-fill position."""
    closings = position.closings
    if not fees_checked:
        all_events = sorted(
            (*position.openings, *closings),
            key=lambda event: (event.time, event.trade.refid),
        )
        for event in all_events:
            _require_result_asset(event)
    reason = (
        "margin_partial_close_unproven" if len(closings) > 1 else "margin_split_opening_unproven"
    )
    if fees_checked:
        _check_closing_sum_bounds(position, request, reason)
    else:
        _check_closing_bounds(position, request, reason)
    for opening in position.openings:
        comparison.move(opening.charge.asset, Decimal(0))
        if not fees_checked:
            _check_fee_and_convert(opening, request, comparison, canonical_order=True)
    for event in closings:
        comparison.move(event.charge.asset, Decimal(event.charge.amount_text))
        if not fees_checked:
            _check_fee_and_convert(event, request, comparison, canonical_order=True)


def _taken(item: _ChargeItem, due: Decimal) -> list[VenueLedgerEntryRecord]:
    """Find the assets that Kraken took, if the conversion brings exactly what was due."""
    came = [row for row in item.conversion if row.asset == item.charge.asset]
    taken = [row for row in item.conversion if row.asset != item.charge.asset]
    _require(
        [Decimal(row.amount_text) for row in came] == [due]
        and due > 0
        and all(Decimal(row.fee_text) == 0 for row in item.conversion)
        and all(Decimal(row.amount_text) < 0 for row in taken)
        and len({row.asset for row in taken}) == len(taken) > 0,
        "margin_conversion_unproven",
    )
    return taken


def _convert_rollover(
    rollover: _Rollover, request: RoundTripRequest, comparison: _Comparison
) -> None:
    """Validate an EURC rollover conversion using exact rational 10% coin bounds."""
    trade, charge = rollover.trade, rollover.charge
    if charge.asset == trade.quote:
        _require(not rollover.conversion, "margin_rollover_unproven")
        return
    due = Decimal(charge.fee_text)
    price = Fraction(trade.cost) / Fraction(trade.size)
    limit_ratio = Fraction(_ROLLOVER_PRICE_LIMIT)
    value, allowance = Fraction(0), Fraction(0)
    try:
        taken = _taken(rollover, due)
    except _RefusedError as exc:
        raise _RefusedError("margin_rollover_unproven") from exc
    taken.sort(key=lambda row: (row.asset, row.venue_ledger_id, row.amount_text, row.fee_text))
    for row in taken:
        _require(row.asset in (trade.quote, trade.base), "margin_rollover_unproven")
        amount = -Decimal(row.amount_text)
        debit_unit = _unit(row.asset, request)
        _require(amount % debit_unit == 0, "margin_rollover_unproven")
        if row.asset == trade.quote:
            value += Fraction(amount)
            allowance += Fraction(debit_unit) / 2 + Fraction(_unit(charge.asset, request))
        else:
            coin_value = Fraction(amount) * price
            value += coin_value
            allowance += coin_value * limit_ratio
        comparison.move(row.asset, -amount)
    _require(abs(value - Fraction(due)) <= allowance, "margin_rollover_unproven")
    comparison.move(charge.asset, due)


def _convert(
    event: _Event,
    request: RoundTripRequest,
    comparison: _Comparison,
    *,
    canonical_order: bool = False,
    enforce_grid: bool = False,
) -> None:
    """Check what Kraken took to pay for a row in EURC, and take it over from the ledger."""
    trade, charge = event.trade, event.charge
    if charge.asset == trade.quote:
        _require(not event.conversion, "margin_conversion_unproven")
        return
    due = Decimal(charge.fee_text) - Decimal(charge.amount_text)
    price = trade.cost / trade.size
    value, allowance = Decimal(0), Decimal(0)
    taken = _taken(event, due)
    if enforce_grid:
        _require(due % _unit(charge.asset, request) == 0, "margin_conversion_unproven")
    if canonical_order:
        taken.sort(key=lambda row: (row.asset, row.venue_ledger_id, row.amount_text, row.fee_text))
    for row in taken:
        _require(row.asset in (trade.quote, trade.base), "margin_third_asset_conversion_unproven")
        amount = -Decimal(row.amount_text)
        if enforce_grid:
            _require(amount % _unit(row.asset, request) == 0, "margin_conversion_unproven")
        if row.asset == trade.quote:
            value += amount
            allowance += _unit(row.asset, request) / 2 + _unit(charge.asset, request)
        else:
            value += amount * price
            allowance += amount * price * _PRICE_LIMIT
        comparison.move(row.asset, -amount)
    _require(abs(value - due) <= allowance, "margin_conversion_rate_unproven")
    comparison.move(charge.asset, due)


def _append_closed_position_steps(
    position: _Position, timeline: list[_TimelineStep], *, canonical: bool
) -> None:
    """Append settlement steps for one closed position, scheduling per-fill checks on rollovers."""
    if len(position.openings) == 1 and position.closing_count == 1:
        opening = position.openings[0]
        closing = position.closing_batches[0].events[0]
        timeline.append(_TimelineStep(_singleton_key(opening, canonical=canonical), opening))
        timeline.append(
            _TimelineStep(
                _singleton_key(closing, canonical=canonical),
                closing,
                _single_result(opening.trade, closing.trade),
                2 * _REPORT_UNIT,
            )
        )
        return
    if canonical:
        reason = (
            "margin_partial_close_unproven"
            if position.closing_count > 1
            else "margin_split_opening_unproven"
        )
        lead = position.openings[0]
        for event in (*position.openings, *position.closings):
            timeline.append(_TimelineStep(_event_canonical_key(event), check_event=event))
        _record_closing_batch_checks(position, timeline, reason)
        last_close = position.closing_batches[-1].events[0]
        timeline.append(
            _TimelineStep(
                (0, last_close.time, 3, 0, lead.trade.base, lead.trade.quote, lead.trade.refid),
                position=position,
            )
        )
        return
    timeline.append(_TimelineStep(_multi_position_key(position), position=position))


def _run_timeline_step(
    step: _TimelineStep,
    request: RoundTripRequest,
    comparison: _Comparison,
    *,
    canonical: bool,
) -> None:
    """Execute one chronologically ordered settlement step."""
    if step.rollover is not None:
        _settle_rollover_step(step.rollover, request, comparison)
    elif step.refusal is not None:
        if step.event is not None:
            _require_result_asset(step.event)
        raise _RefusedError(step.refusal)
    elif step.check_batch is not None:
        _check_closing_batch_bounds(
            step.check_batch.side, step.check_batch.batch, request, step.check_batch.reason
        )
    elif step.position is not None:
        _settle_multi_position(step.position, request, comparison, fees_checked=canonical)
    elif step.check_event is not None:
        _require_result_asset(step.check_event)
        _check_fee_and_convert(
            step.check_event,
            request,
            comparison,
            canonical_order=True,
            enforce_grid=canonical,
        )
    else:
        _settle_single_event(
            step,
            request,
            comparison,
            canonical_order=canonical,
            enforce_grid=canonical,
        )


def _evaluate(request: RoundTripRequest) -> RoundTripResult:
    """Follow the position of each market. A clear difference wins over an open rounding."""
    comparison = _Comparison()
    prepared = _events(request)
    canonical = prepared.has_rollovers
    collected = _collect_positions(prepared, request)
    timeline = list(collected.steps)
    for position in collected.closed:
        _append_closed_position_steps(position, timeline, canonical=canonical)
    for step in sorted(timeline, key=lambda item: item.sort_key):
        _run_timeline_step(step, request, comparison, canonical=canonical)
    agrees = "different" not in comparison.findings
    _require(not agrees or "open" not in comparison.findings, "rounding_unproven")
    return RoundTripResult(None, agrees, comparison.movements)


def evaluate_round_trips(request: RoundTripRequest) -> RoundTripResult:
    """Compare every closed trade with leverage with its rows in Kraken's ledger.

    Args:
        request: The fills, their rows and the decimals of each asset.

    Returns:
        What the account should have gained and lost, and whether the rows agree with
        the fills, or the first reason for a refusal.
    """
    try:
        with localcontext(Context(prec=160)):
            return _evaluate(request)
    except _RefusedError as exc:
        return RoundTripResult(str(exc), False, {})
