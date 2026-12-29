"""Settle closed trades with leverage against what Kraken posted for them.

Kraken lends the money or the coins for a trade with leverage, so they never pass through
the account. Its ledger only shows what the trade costs or brings:

- ``margin``: one row for each fill, with its fee and, if it closes a position, its result.
- ``rollover``: a charge for a position that stays open, about every four hours.
- ``collateralconversion``: other assets that Kraken took to pay for one of these rows, and
  what it got for them. They have the time and the trade ID of that row.

For a pair against the euro, Kraken can lend the stablecoin EURC and exchange it one to one.
The rows of such a trade can therefore be in EURC instead of euros.

Recorded fills show how the amounts fit together. Some of them are T7 to T14 in
``tests/fixtures/margin_ledger_slice1.json``.

- The posted fee is the reported fee, rounded half up to the decimals of the posted asset.
- The posted result is the cost of the sale minus the cost of the purchase, rounded in the
  same way. It is zero for a fill that opens a position.
- A conversion brings exactly the fee minus the result. The assets taken for it were worth
  that amount, apart from the rounding and at most 0.03%.

Other cases are documented by Kraken or plausible, but not recorded yet. They pass within
these limits:

- Several fills close one position. Kraken closes the oldest part first, but nothing shows
  how it rounds the parts. So only the sum of the results is checked.
- A conversion brings less, or there is none, because the account already held some of the
  asset. The running balances of the ledger show whether that is true.
- Both assets of the pair are worth their price in the trade, give or take 2%. It is 10% for
  a rollover, because that price can be hours old, and for any other asset, because Kraken
  charges up to 5% for converting it.
- A rollover takes at most 0.05% of the opening cost, and there is at most one more of them
  than the position has been open for periods of four hours. Kraken lists up to 0.025%, but
  it can change its rates.

Everything else is refused: a pair against another currency than the euro, a charge in
another asset than euros or EURC, a position that stays open, a fill that turns a long into
a short, and a row or a fill without its partner.

Sources:
    https://support.kraken.com/articles/margin-conversion-eea
    https://support.kraken.com/articles/202966956-settling-or-closing-a-spot-position-on-margin
    https://support.kraken.com/articles/206161568-what-are-the-fees-opening-and-rollover-for-trading-using-margin-
"""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from decimal import ROUND_HALF_UP
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from typing import Final
from typing import Literal

from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

LEVERAGE_TYPES: Final = frozenset({"margin", "collateralconversion", "rollover"})
"""Types of the rows that a trade with leverage leaves in the ledger."""
_CHARGED_IN: Final[Mapping[str, frozenset[str]]] = {"ZEUR": frozenset({"ZEUR", "EURC"})}
"""Assets in which Kraken books a charge, by the second asset of the pair. They are worth
the same, because Kraken exchanges them one to one."""
_REPORT_UNIT = Decimal("0.00000001")
"""Unit of the last decimal that Kraken reports for the cost and the fee of a trade."""
_PRICE_LIMIT = Decimal("0.02")
_WIDE_PRICE_LIMIT = Decimal("0.1")
_ROLLOVER_LIMIT = Decimal("0.0005")
_ROLLOVER_SECONDS = 4 * 60 * 60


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

    The fills keep the order in which they were stored. ``postings`` holds the rows of
    ``LEVERAGE_TYPES`` only. ``decimals`` says how finely Kraken posts each asset.
    ``reference_prices`` can hold the price of an asset that a conversion took, by the
    ledger ID of that row and in the second asset of the pair. Without it, the price of the
    trade itself is used, and that only covers the traded coin.
    """

    trades: Sequence[LeveragedTrade]
    postings: Sequence[VenueLedgerEntryRecord]
    decimals: Mapping[str, int]
    reference_prices: Mapping[str, Decimal]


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
    """One leveraged fill or rollover and its simultaneous conversions."""

    time: Decimal
    charge: VenueLedgerEntryRecord
    conversions: tuple[VenueLedgerEntryRecord, ...]


@dataclass
class _Opening:
    """An opening fill and the rollover charges attributed to it so far."""

    time: Decimal
    rollovers: int = 0


@dataclass
class _Trip:
    """The signed position and reported cost of one round trip in progress."""

    size: Decimal = Decimal(0)
    result: Decimal = Decimal(0)
    fills: int = 0
    openings: dict[str, _Opening] = field(default_factory=dict)
    closings: list[VenueLedgerEntryRecord] = field(default_factory=list)


@dataclass
class _Comparison:
    """Collect expected movements and findings that may affect the verdict."""

    movements: dict[str, Decimal] = field(default_factory=dict)
    findings: set[Literal["open", "different"]] = field(default_factory=set)

    def move(self, asset: str, amount: Decimal) -> None:
        """Accumulate the expected change for a raw asset code."""
        self.movements[asset] = self.movements.get(asset, Decimal(0)) + amount

    def rounded(
        self, reported: Decimal, posted: Decimal, unit: Decimal, margin: Decimal
    ) -> Decimal:
        """Keep the half-up value and record any rounding doubt or difference."""
        expected = reported.quantize(unit, rounding=ROUND_HALF_UP)
        if posted != expected:
            low = (reported - margin).quantize(unit, rounding=ROUND_HALF_UP)
            high = (reported + margin).quantize(unit, rounding=ROUND_HALF_UP)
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


def _event(time: Decimal, rows: list[VenueLedgerEntryRecord]) -> _Event:
    """Separate the single charge from the conversion rows of one event."""
    charges = [row for row in rows if row.ledger_type in ("margin", "rollover")]
    _require(len(charges) <= 1, "ambiguous_trade_legs")
    _require(
        bool(charges)
        and all(row.ledger_type in LEVERAGE_TYPES and not row.subtype for row in rows),
        "unsupported_posting",
    )
    return _Event(time, charges[0], tuple(row for row in rows if row is not charges[0]))


def _events(request: RoundTripRequest) -> list[_Event]:
    """Group exact times and bind the margin events to the local fill sequence."""
    groups: dict[tuple[str, Decimal], list[VenueLedgerEntryRecord]] = {}
    for row in request.postings:
        groups.setdefault((row.refid, Decimal(row.ledger_time_text)), []).append(row)
    events = [_event(time, rows) for (_, time), rows in groups.items()]
    margin_ids = [event.charge.refid for event in events if event.charge.ledger_type == "margin"]
    trade_order = {trade.refid: index for index, trade in enumerate(request.trades)}
    _require(len(set(margin_ids)) == len(margin_ids), "ambiguous_trade_legs")
    _require(len(trade_order) == len(request.trades), "ambiguous_trade_legs")
    _require(trade_order.keys() == set(margin_ids), "unattributed_trade_legs")
    _require(all(event.charge.refid in trade_order for event in events), "unattributed_trade_legs")
    return sorted(events, key=lambda event: (event.time, trade_order[event.charge.refid]))


def _price(
    row: VenueLedgerEntryRecord, trade: LeveragedTrade, request: RoundTripRequest
) -> Decimal:
    """Price a debit by the given price, or by the trade itself for the traded coin."""
    if row.asset in _CHARGED_IN[trade.quote]:
        return Decimal(1)
    price = request.reference_prices.get(row.venue_ledger_id)
    if price is None and row.asset == trade.base:
        return trade.cost / trade.size
    if price is None:
        raise _RefusedError("conversion_price_missing")
    _require(price.is_finite() and price > 0, "conversion_rate_unproven")
    return price


def _conversion(
    event: _Event,
) -> tuple[VenueLedgerEntryRecord, list[VenueLedgerEntryRecord]]:
    """Split a conversion into what came in for the charge and the assets that went out."""
    came = [row for row in event.conversions if row.asset == event.charge.asset]
    went = [row for row in event.conversions if row.asset != event.charge.asset]
    _require(
        len(came) == 1
        and bool(went)
        and Decimal(came[0].amount_text) > 0
        and all(Decimal(row.amount_text) < 0 for row in went)
        and len({row.asset for row in went}) == len(went)
        and all(Decimal(row.fee_text) == 0 for row in event.conversions),
        "unsupported_posting",
    )
    return came[0], went


def _convert(
    event: _Event, trade: LeveragedTrade, request: RoundTripRequest, comparison: _Comparison
) -> None:
    """Check what Kraken took to pay for a charge, and take it over from the ledger."""
    if not event.conversions:
        return
    charge = event.charge
    credit, debits = _conversion(event)
    amount = Decimal(credit.amount_text)
    _require(
        amount <= Decimal(charge.fee_text) - Decimal(charge.amount_text), "unsupported_posting"
    )
    known = {trade.base, *_CHARGED_IN[trade.quote]}
    current = charge.ledger_type == "margin" and all(row.asset in known for row in debits)
    value = Decimal(0)
    allowance = amount * (_PRICE_LIMIT if current else _WIDE_PRICE_LIMIT)
    allowance += _unit(credit.asset, request)
    for debit in debits:
        unit = _unit(debit.asset, request)
        price = _price(debit, trade, request)
        quantity = Decimal(debit.amount_text)
        value -= quantity * price
        allowance += unit * price
        comparison.move(debit.asset, quantity)
    _require(abs(value - amount) <= allowance, "conversion_rate_unproven")
    comparison.move(credit.asset, amount)


def _rollover(
    event: _Event,
    trade: LeveragedTrade,
    trip: _Trip,
    unit: Decimal,
    comparison: _Comparison,
) -> None:
    """Take over the charge for an open position, if its size and its time are plausible."""
    opening = trip.openings.get(trade.refid)
    if opening is None:
        raise _RefusedError("unattributed_trade_legs")
    fee = Decimal(event.charge.fee_text)
    _require(Decimal(event.charge.amount_text) == 0 and fee > 0, "unsupported_posting")
    _require(
        fee <= trade.cost * _ROLLOVER_LIMIT + unit
        and event.time - opening.time >= opening.rollovers * _ROLLOVER_SECONDS,
        "rollover_unproven",
    )
    opening.rollovers += 1
    comparison.move(event.charge.asset, -fee)


def _close(trip: _Trip, request: RoundTripRequest, comparison: _Comparison) -> None:
    """Compare the result of a closed position. The last closing carries a difference."""
    margin = _REPORT_UNIT * trip.fills
    last = trip.closings[-1]
    unit = _unit(last.asset, request)
    if len(trip.closings) == 1:
        amount = comparison.rounded(trip.result, Decimal(last.amount_text), unit, margin)
        comparison.move(last.asset, amount)
        return
    amounts = [Decimal(row.amount_text) for row in trip.closings]
    allowance = margin + sum(_unit(row.asset, request) / 2 for row in trip.closings)
    if abs(sum(amounts) - trip.result) > allowance:
        comparison.findings.add("different")
        amounts[-1] = (trip.result - sum(amounts[:-1])).quantize(unit, rounding=ROUND_HALF_UP)
    for row, amount in zip(trip.closings, amounts, strict=True):
        comparison.move(row.asset, amount)


def _fill(
    event: _Event, trade: LeveragedTrade, trip: _Trip, unit: Decimal, comparison: _Comparison
) -> None:
    """Add one fill to the position of its market and check its fee."""
    size = trade.size if trade.side == "buy" else -trade.size
    after = trip.size + size
    _require(trip.size * after >= 0, "margin_position_crossed")
    if trip.size * size >= 0:
        trip.openings[trade.refid] = _Opening(event.time)
        if Decimal(event.charge.amount_text) != 0:
            comparison.findings.add("different")
    else:
        trip.closings.append(event.charge)
    trip.size = after
    trip.fills += 1
    trip.result += trade.cost if trade.side == "sell" else -trade.cost
    fee = comparison.rounded(trade.fee, Decimal(event.charge.fee_text), unit, _REPORT_UNIT)
    comparison.move(event.charge.asset, -fee)


def _evaluate(request: RoundTripRequest) -> RoundTripResult:
    """Follow the position of each market. A clear difference wins over an open rounding."""
    trades = {trade.refid: trade for trade in request.trades}
    trips: dict[tuple[str, str], _Trip] = {}
    comparison = _Comparison()
    for event in _events(request):
        trade = trades[event.charge.refid]
        asset = event.charge.asset
        _require(asset in _CHARGED_IN.get(trade.quote, ()), "unsupported_result_asset")
        unit = _unit(asset, request)
        market = trade.base, trade.quote
        trip = trips.setdefault(market, _Trip())
        if event.charge.ledger_type == "rollover":
            _rollover(event, trade, trip, unit, comparison)
        else:
            _fill(event, trade, trip, unit, comparison)
            if trip.size == 0:
                _close(trip, request, comparison)
                del trips[market]
        _convert(event, trade, request, comparison)
    _require(not trips, "margin_position_open")
    agrees = "different" not in comparison.findings
    _require(not agrees or "open" not in comparison.findings, "rounding_unproven")
    return RoundTripResult(None, agrees, comparison.movements)


def evaluate_round_trips(request: RoundTripRequest) -> RoundTripResult:
    """Compare every closed trade with leverage with its rows in Kraken's ledger.

    Args:
        request: The fills, their rows, the decimals of each asset and optional prices.

    Returns:
        What the account should have gained and lost, and whether the rows agree with
        the fills, or the first reason for a refusal.
    """
    try:
        with localcontext(Context(prec=160)):
            return _evaluate(request)
    except _RefusedError as exc:
        return RoundTripResult(str(exc), False, {})
