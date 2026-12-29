"""Settle closed trades with leverage against what Kraken posted for them.

Kraken lends the money or the coins for a trade with leverage, so they never pass through
the account. Its ledger only shows what the trade costs or brings:

- ``margin``: one row for each fill, with its fee and, if it closes a position, its result.
- ``collateralconversion``: the assets that Kraken took to pay for a ``margin`` row in EURC,
  and the EURC that it got for them. They have the time and the trade ID of that row.
- ``rollover``: a charge for a position that is open for hours.

For a pair against the euro, Kraken can lend the stablecoin EURC and exchange it one to one.
The ``margin`` row can therefore be in EURC instead of euros.

Only the recorded shape is accepted: one fill opens a position, and one fill closes all of
it. T7 to T14 in ``tests/fixtures/margin_ledger_slice1.json`` are such trades. They show how
the amounts fit together:

- The posted fee is the reported fee, rounded half up to the decimals of the posted asset.
- The posted result is the cost of the sale minus the cost of the purchase, rounded in the
  same way. A fill that opens a position has none.
- A row in EURC comes with a conversion that brings exactly the fee minus the result. Kraken
  takes euros, the traded coin or both for it.
- Euros were taken one to one, rounded to their last decimal. So half a unit of the euro is
  allowed, and one unit of EURC because the fee and the result are rounded as well.
- The coin was taken at the price of the trade, give or take 0.03%. The limit is 1%, less
  than the smallest fee that Kraken names for a conversion (1.5%).

Other shapes are refused under their own name until there is a recorded example:

- ``margin_split_opening_unproven``: several fills open one position.
- ``margin_partial_close_unproven``: a fill closes more or less than the whole position.
- ``margin_fill_order_unproven``: two fills of one market have the same time, so nobody can
  tell which one came first.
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
"""Assets in which Kraken books the fee and the result, by the second asset of the pair."""
_REPORT_UNIT: Final = Decimal("0.00001")
"""Kraken reports a cost or a fee with five decimals or more, and may have rounded it."""
_PRICE_LIMIT: Final = Decimal("0.01")
"""How far the price in a conversion may be from the price of the trade."""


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
    others = tuple(row for row in rows if row.ledger_type != "margin")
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
    """Put every fill beside its rows, in the order of their times in the ledger."""
    _require(
        all(row.ledger_type != "rollover" for row in request.postings), "margin_rollover_unproven"
    )
    rows: dict[str, list[VenueLedgerEntryRecord]] = {}
    for row in request.postings:
        rows.setdefault(row.refid, []).append(row)
    trades = {trade.refid: trade for trade in request.trades}
    _require(len(trades) == len(request.trades), "ambiguous_trade_legs")
    _require(trades.keys() == rows.keys(), "unattributed_trade_legs")
    events = [_event(trade, rows[refid]) for refid, trade in trades.items()]
    moments = {(event.time, event.trade.base, event.trade.quote) for event in events}
    _require(len(moments) == len(events), "margin_fill_order_unproven")
    return sorted(events, key=lambda event: event.time)


def _result(opening: LeveragedTrade, closing: LeveragedTrade) -> Decimal:
    """Take the cost of the purchase from the cost of the sale."""
    _require(closing.side != opening.side, "margin_split_opening_unproven")
    _require(closing.size == opening.size, "margin_partial_close_unproven")
    if closing.side == "sell":
        return closing.cost - opening.cost
    return opening.cost - closing.cost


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
    opened: dict[tuple[str, str], LeveragedTrade] = {}
    comparison = _Comparison()
    for event in _events(request):
        trade, charge = event.trade, event.charge
        _require(charge.asset in _CHARGED_IN.get(trade.quote, ()), "unsupported_result_asset")
        market = trade.base, trade.quote
        opening = opened.pop(market, None)
        result, uncertain = Decimal(0), Decimal(0)
        if opening is None:
            opened[market] = trade
        else:
            result, uncertain = _result(opening, trade), 2 * _REPORT_UNIT
        for sign, reported, text, doubt in (
            (1, result, charge.amount_text, uncertain),
            (-1, trade.fee, charge.fee_text, _REPORT_UNIT),
        ):
            posted = comparison.rounded(
                reported, Decimal(text), _unit(charge.asset, request), doubt
            )
            comparison.move(charge.asset, sign * posted)
        _convert(event, request, comparison)
    _require(not opened, "margin_position_open")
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
