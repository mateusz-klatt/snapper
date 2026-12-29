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

Other shapes or failed bounds are refused under their own name:

- ``margin_split_opening_unproven``: a position with several openings and one closing fails
  the result sum or opening-price bounds.
- ``margin_partial_close_unproven``: a closing fill exceeds the open position, or a position
  with several closings fails the result sum or opening-price bounds.
- ``margin_fill_order_unproven``: fills of one market at the same time mix purchases and
  sales, or end a position while another fill of that market has the same time.
- ``margin_rollover_unproven``: there is a charge for an open position.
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
"""

import math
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
_MEET_IN_MIDDLE_LIMIT: Final = 20
"""Maximum batch size evaluated by meet-in-the-middle before exact bitset subset-sum."""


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
    asset.
    """

    trades: Sequence[LeveragedTrade]
    postings: Sequence[VenueLedgerEntryRecord]
    decimals: Mapping[str, int]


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
class _Event:
    """One fill with its ``margin`` row and the conversion that paid for it."""

    time: Decimal
    trade: LeveragedTrade
    charge: VenueLedgerEntryRecord
    conversion: tuple[VenueLedgerEntryRecord, ...]


@dataclass(frozen=True)
class _ClosingCheck:
    """One closing fill with the opening price range and fill count seen up to its time."""

    event: _Event
    min_open_price: Fraction
    max_open_price: Fraction
    fills_so_far: int


@dataclass
class _Position:
    """One margin position tracked from its first opening fill until flat."""

    side: Literal["buy", "sell"]
    open_size: Decimal = Decimal(0)
    openings: list[_Event] = field(default_factory=list)
    closings: list[_ClosingCheck] = field(default_factory=list)
    min_open_price: Fraction | None = None
    max_open_price: Fraction | None = None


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


def _require(proven: bool, reason: str) -> None:
    """Refuse the comparison with a stable reason."""
    if not proven:
        raise _RefusedError(reason)


def _unit(asset: str, request: RoundTripRequest) -> Decimal:
    """Find the smallest posting unit of a raw asset."""
    _require(asset in request.decimals, "missing_posting_rule")
    return Decimal(1).scaleb(-request.decimals[asset])


def _event(trade: LeveragedTrade, rows: list[VenueLedgerEntryRecord]) -> _Event:
    """Find the one ``margin`` row of a fill. All of its rows have to have the same time."""
    charges = [row for row in rows if row.ledger_type == "margin"]
    others = tuple(
        sorted(
            (row for row in rows if row.ledger_type != "margin"),
            key=lambda row: (row.asset, row.venue_ledger_id, row.amount_text, row.fee_text),
        )
    )
    times = {Decimal(row.ledger_time_text) for row in rows}
    _require(len(charges) <= 1, "ambiguous_trade_legs")
    _require(
        len(charges) == len(times) == 1
        and all(row.ledger_type == "collateralconversion" for row in others)
        and not any(row.subtype for row in rows),
        "unsupported_posting",
    )
    return _Event(times.pop(), trade, charges[0], others)


def _events(request: RoundTripRequest) -> list[_Event]:
    """Put every fill beside its rows in canonical trade-ID order."""
    _require(
        all(row.ledger_type != "rollover" for row in request.postings), "margin_rollover_unproven"
    )
    rows: dict[str, list[VenueLedgerEntryRecord]] = {}
    for row in request.postings:
        rows.setdefault(row.refid, []).append(row)
    trades = {trade.refid: trade for trade in request.trades}
    _require(len(trades) == len(request.trades), "ambiguous_trade_legs")
    _require(trades.keys() == rows.keys(), "unattributed_trade_legs")
    return [_event(trade, rows[refid]) for refid, trade in sorted(trades.items())]


def _decimal_scale(value: Decimal) -> int:
    """Return the non-negative decimal digit count needed to scale ``value`` to an integer."""
    exponent = value.as_tuple().exponent
    assert isinstance(exponent, int)
    return max(0, -exponent)


def _subset_sums(values: Sequence[int], limit: int) -> set[int]:
    """Return all subset sums of ``values`` up to ``limit``."""
    totals: set[int] = {0}
    for value in values:
        totals.update([total + value for total in totals if total + value <= limit])
    return totals


def _subset_reaches_target(sizes: Sequence[Decimal], target: Decimal) -> bool:
    """Return True iff some non-empty subset of ``sizes`` sums exactly to ``target``."""
    relevant = [size for size in sizes if size <= target]
    if not relevant or sum(relevant, Decimal(0)) < target:
        return False
    scale = max(_decimal_scale(value) for value in (*relevant, target))
    scaled = [int(value.scaleb(scale)) for value in relevant]
    scaled_target = int(target.scaleb(scale))
    divisor = math.gcd(*scaled)
    if scaled_target % divisor != 0:
        return False
    reduced = [value // divisor for value in scaled]
    reduced_target = scaled_target // divisor
    if len(reduced) <= _MEET_IN_MIDDLE_LIMIT:
        mid = len(reduced) // 2
        left = _subset_sums(reduced[:mid], reduced_target)
        right = _subset_sums(reduced[mid:], reduced_target)
        return any((reduced_target - total) in left for total in right)
    bits = 1
    mask = (1 << (reduced_target + 1)) - 1
    for value in reduced:
        bits |= (bits << value) & mask
    return bool((bits >> reduced_target) & 1)


def _apply_opening_batch(
    position: _Position | None, side: Literal["buy", "sell"], batch: Sequence[_Event]
) -> _Position:
    """Add same-side opening fills to a new or open position regardless of storage order."""
    current = _Position(side=side) if position is None else position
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
        if len(batch) > 1 and _subset_reaches_target(
            [event.trade.size for event in batch], position.open_size
        ):
            raise _RefusedError("margin_fill_order_unproven")
        raise _RefusedError("margin_partial_close_unproven")
    assert position.min_open_price is not None and position.max_open_price is not None
    fills_so_far = len(position.openings) + len(position.closings) + len(batch)
    for event in batch:
        position.closings.append(
            _ClosingCheck(event, position.min_open_price, position.max_open_price, fills_so_far)
        )
    position.open_size -= batch_size
    if position.open_size == 0:
        closed.append(position)
        return None
    return position


def _collect_positions(events: Sequence[_Event]) -> list[_Position]:
    """Group events by market and ledger time into closed flat-to-flat positions."""
    by_market: dict[tuple[str, str], dict[Decimal, list[_Event]]] = {}
    for event in events:
        market = (event.trade.base, event.trade.quote)
        by_market.setdefault(market, {}).setdefault(event.time, []).append(event)
    closed: list[_Position] = []
    for _, timed_batches in sorted(by_market.items()):
        position: _Position | None = None
        for _, raw_batch in sorted(timed_batches.items()):
            batch = sorted(raw_batch, key=lambda event: event.trade.refid)
            sides = {event.trade.side for event in batch}
            _require(len(sides) == 1, "margin_fill_order_unproven")
            side = sides.pop()
            if position is None or side == position.side:
                position = _apply_opening_batch(position, side, batch)
            else:
                position = _apply_closing_batch(position, batch, closed)
        _require(position is None, "margin_position_open")
    closed.sort(
        key=lambda item: (
            item.openings[0].time,
            item.openings[0].trade.base,
            item.openings[0].trade.quote,
            item.openings[0].trade.refid,
        )
    )
    return closed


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
    event: _Event, request: RoundTripRequest, comparison: _Comparison
) -> None:
    """Check one fill's posted fee, record its movement, and validate its conversion."""
    trade, charge = event.trade, event.charge
    expected_fee = comparison.rounded(
        trade.fee, Decimal(charge.fee_text), _unit(charge.asset, request), _REPORT_UNIT
    )
    comparison.move(charge.asset, -expected_fee)
    _convert(event, request, comparison)


def _settle_single_event(
    event: _Event,
    reported: Decimal,
    doubt: Decimal,
    request: RoundTripRequest,
    comparison: _Comparison,
) -> None:
    """Apply exact #1290 per-event validation and movement booking."""
    _require_result_asset(event)
    charge = event.charge
    expected = comparison.rounded(
        reported, Decimal(charge.amount_text), _unit(charge.asset, request), doubt
    )
    comparison.move(charge.asset, expected)
    _check_fee_and_convert(event, request, comparison)


def _check_closing_bounds(position: _Position, request: RoundTripRequest, reason: str) -> None:
    """Check sum and exact rational opening-price bounds for a multi-fill position."""
    open_cost = sum((event.trade.cost for event in position.openings), Decimal(0))
    close_cost = sum((item.event.trade.cost for item in position.closings), Decimal(0))
    total_expected = close_cost - open_cost if position.side == "buy" else open_cost - close_cost
    total_posted = sum(
        (Decimal(item.event.charge.amount_text) for item in position.closings), Decimal(0)
    )
    sum_allowance = sum(
        (_unit(item.event.charge.asset, request) / 2 for item in position.closings), Decimal(0)
    )
    _require(abs(total_posted - total_expected) <= sum_allowance, reason)
    for item in position.closings:
        trade, charge = item.event.trade, item.event.charge
        trade_cost = Fraction(trade.cost)
        trade_size = Fraction(trade.size)
        if position.side == "buy":
            low = trade_cost - item.max_open_price * trade_size
            high = trade_cost - item.min_open_price * trade_size
        else:
            low = item.min_open_price * trade_size - trade_cost
            high = item.max_open_price * trade_size - trade_cost
        allowance = (
            Fraction(_unit(charge.asset, request)) / 2 + Fraction(_REPORT_UNIT) * item.fills_so_far
        )
        posted = Fraction(Decimal(charge.amount_text))
        _require(low - allowance <= posted <= high + allowance, reason)


def _settle_multi_position(
    position: _Position, request: RoundTripRequest, comparison: _Comparison
) -> None:
    """Check asset support, result bounds, fees, and conversions for a multi-fill position."""
    all_events = sorted(
        (*position.openings, *(item.event for item in position.closings)),
        key=lambda event: (event.time, event.trade.refid),
    )
    for event in all_events:
        _require_result_asset(event)
    reason = (
        "margin_partial_close_unproven"
        if len(position.closings) > 1
        else "margin_split_opening_unproven"
    )
    _check_closing_bounds(position, request, reason)
    for opening in position.openings:
        charge = opening.charge
        expected = comparison.rounded(
            Decimal(0), Decimal(charge.amount_text), _unit(charge.asset, request), Decimal(0)
        )
        comparison.move(charge.asset, expected)
        _check_fee_and_convert(opening, request, comparison)
    for item in position.closings:
        event = item.event
        comparison.move(event.charge.asset, Decimal(event.charge.amount_text))
        _check_fee_and_convert(event, request, comparison)


def _taken(event: _Event, due: Decimal) -> list[VenueLedgerEntryRecord]:
    """Find the assets that Kraken took, if the conversion brings exactly what was due."""
    came = [row for row in event.conversion if row.asset == event.charge.asset]
    taken = [row for row in event.conversion if row.asset != event.charge.asset]
    _require(
        [Decimal(row.amount_text) for row in came] == [due]
        and due > 0
        and all(Decimal(row.fee_text) == 0 for row in event.conversion)
        and all(Decimal(row.amount_text) < 0 for row in taken)
        and len({row.asset for row in taken}) == len(taken) > 0,
        "margin_conversion_unproven",
    )
    return taken


def _convert(event: _Event, request: RoundTripRequest, comparison: _Comparison) -> None:
    """Check what Kraken took to pay for a row in EURC, and take it over from the ledger."""
    trade, charge = event.trade, event.charge
    if charge.asset == trade.quote:
        _require(not event.conversion, "margin_conversion_unproven")
        return
    due = Decimal(charge.fee_text) - Decimal(charge.amount_text)
    price = trade.cost / trade.size
    value, allowance = Decimal(0), Decimal(0)
    for row in _taken(event, due):
        _require(row.asset in (trade.quote, trade.base), "margin_third_asset_conversion_unproven")
        amount = -Decimal(row.amount_text)
        if row.asset == trade.quote:
            value += amount
            allowance += _unit(row.asset, request) / 2 + _unit(charge.asset, request)
        else:
            value += amount * price
            allowance += amount * price * _PRICE_LIMIT
        comparison.move(row.asset, -amount)
    _require(abs(value - due) <= allowance, "margin_conversion_rate_unproven")
    comparison.move(charge.asset, due)


def _evaluate(request: RoundTripRequest) -> RoundTripResult:
    """Follow the position of each market. A clear difference wins over an open rounding."""
    comparison = _Comparison()
    single_steps: list[tuple[Decimal, str, str, str, _Event, Decimal, Decimal]] = []
    multi_positions: list[_Position] = []
    for position in _collect_positions(_events(request)):
        if len(position.openings) == 1 and len(position.closings) == 1:
            opening = position.openings[0]
            closing = position.closings[0].event
            single_steps.append(
                (
                    opening.time,
                    opening.trade.base,
                    opening.trade.quote,
                    opening.trade.refid,
                    opening,
                    Decimal(0),
                    Decimal(0),
                )
            )
            single_steps.append(
                (
                    closing.time,
                    closing.trade.base,
                    closing.trade.quote,
                    closing.trade.refid,
                    closing,
                    _single_result(opening.trade, closing.trade),
                    2 * _REPORT_UNIT,
                )
            )
        else:
            multi_positions.append(position)
    for _, _, _, _, event, reported, doubt in sorted(single_steps, key=lambda item: item[:4]):
        _settle_single_event(event, reported, doubt, request, comparison)
    for position in multi_positions:
        _settle_multi_position(position, request, comparison)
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
