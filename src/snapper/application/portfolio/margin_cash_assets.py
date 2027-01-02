"""Raw asset codes, exact totals and the rounding check of the Kraken cash comparison.

The comparison follows every posting under Kraken's own code, such as ``ZEUR``.
Codes, classes, names and decimals come from Kraken's asset and pair lists. This
module reads and writes nothing.

Kraken posts euros with four decimals, but reports the cost and the fee of a trade
with up to eight. No published rule says how it rounds. The comparison rounds half
up, because the recorded trades fit that:

- Purchases for 4.88295 and 4.88145 EUR were posted as 4.8830 and 4.8815.
- A sale for 4.87995 EUR was posted as 4.8800.
- Ten fees went to the nearest unit.

The posting itself decides every trade. It is what really moved, so nothing is open
when it has the half up value. That settles this one amount. It proves no general rule
of Kraken, neither for the next trade nor for another asset. A correct posting can also
miss this value. The report may have been rounded itself and only look like an exact
half, and an asset with more decimals than the report has digits that the report never
showed.

So each amount has a range of postings that rounding can explain. It starts from the
report, give or take one unit of its eighth decimal. The quantity is exact and gets
no such margin, and neither does the fee of the asset that paid none, which has to be
zero. Both ends are then rounded to the decimals of the posting: to the nearest unit
for euros, which the recorded trades prove, and outwards for all other assets. An
interval with a posting inside this range is refused. A posting outside of it, or in
the wrong direction, is a difference that the comparison has to report, even if the
rounding of another amount is open.

Sources:
    https://docs.kraken.com/api-reference/market-data/get-asset-info
    https://support.kraken.com/articles/201988998-decimal-precision-for-api-calculations
"""

import re
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_CEILING
from decimal import ROUND_FLOOR
from decimal import ROUND_HALF_DOWN
from decimal import ROUND_HALF_UP
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from typing import Literal
from typing import Protocol

from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashTradeGroup
from snapper.application.portfolio.margin_ledger_order import order_postings
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_STREAM = "spot"
_CURRENCY = "currency"
_AMOUNT = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_SIGNED_AMOUNT = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_DECIMALS = re.compile(r"[0-9]{1,2}")
_MAX_TEXT = 64
_MAX_DECIMALS = 62
_PRECISION = 160
_REQUIRED_BALANCE_FIELDS = frozenset({"balance", "hold_trade"})
_BALANCE_FIELDS = _REQUIRED_BALANCE_FIELDS | frozenset({"credit", "credit_used"})
_REPORT_UNIT = Decimal("0.00000001")
"""Unit of the last decimal that Kraken reports for the cost and the fee of a trade."""
_NEAREST = frozenset({"ZEUR"})
"""Assets for which recorded trades prove that Kraken posts the nearest unit."""
_SHORT_NAMES = {"BTC": "XBT", "DOGE": "XDG"}
"""Snapper's asset names for which Kraken's list has another short name."""


class CashExecutionText(Protocol):
    """The parts of a local execution that name its trade and hold its exact amounts."""

    @property
    def refid(self) -> str | None:
        """Name the trade like its postings do.

        Returns:
            Kraken's trade ID, or None when it is not known.
        """

    @property
    def instrument(self) -> str:
        """Name the traded pair.

        Returns:
            Snapper's instrument, such as ``XRP-EUR``.
        """

    @property
    def side(self) -> str:
        """Tell in which direction the first asset moved.

        Returns:
            ``buy`` or ``sell``.
        """

    @property
    def size_decimal(self) -> str | None:
        """Quote the traded quantity.

        Returns:
            Quantity of the first asset, as Kraken wrote it.
        """

    @property
    def counter_amount_decimal(self) -> str | None:
        """Quote the cost without the fee.

        Returns:
            Amount of the second asset, as Kraken wrote it.
        """

    @property
    def fee_decimal(self) -> str | None:
        """Quote the fee.

        Returns:
            Fee, as Kraken wrote it.
        """

    @property
    def fee_asset(self) -> str:
        """Name the asset that paid the fee.

        Returns:
            Snapper's asset name, such as ``EUR``.
        """


@dataclass(frozen=True)
class CashBalanceResult:
    """Totals of one balance reply, or the reason why they can't be used."""

    balances: tuple[CashBalance, ...]
    reason: str | None


@dataclass(frozen=True, kw_only=True)
class CashAssetRequest:
    """Everything that moved between two cuts, with the lists that explain its codes.

    ``native_assets`` holds the rows of Kraken's asset list by raw code.
    ``native_pairs`` holds the rows of its pair list by Snapper's instrument.
    ``executions`` and ``postings`` cover exactly the time after the opening cut up to
    the closing one. Postings can come in any order.
    """

    native_assets: Mapping[str, JsonValue]
    native_pairs: Mapping[str, JsonValue]
    opening_balances: tuple[CashBalance, ...]
    closing_balances: tuple[CashBalance, ...]
    executions: Sequence[CashExecutionText]
    postings: Sequence[VenueLedgerEntryRecord]
    trade_groups: tuple[CashTradeGroup, ...] = ()


@dataclass(frozen=True)
class CashAssetEvidence:
    """What the cash certificate needs to know about the assets of one interval."""

    instrument_assets: Mapping[str, tuple[CashAsset, CashAsset]]
    fee_assets: Mapping[str, CashAsset]
    posting_streams: Mapping[tuple[str, str], str]
    posting_rules: tuple[CashHalfUpPolicy, ...]
    opening_balances: tuple[CashBalance, ...]
    closing_balances: tuple[CashBalance, ...]


@dataclass(frozen=True)
class CashAssetResult:
    """The evidence, or the reason why a name, a total or a rounding rule is open."""

    evidence: CashAssetEvidence | None
    reason: str | None


@dataclass(frozen=True)
class _Listed:
    """One currency with Kraken's short name and the decimals that Kraken keeps for it."""

    asset: CashAsset
    short_name: JsonValue
    decimals: int


@dataclass(frozen=True)
class _Moved:
    """What one posting did to a balance, and the fee that it took."""

    amount: Decimal
    fee: Decimal


@dataclass(frozen=True)
class _Leg:
    """One amount of a trade as it was reported and as it was posted.

    ``margin`` says how far the report can be from the exact amount.
    """

    listed: _Listed
    reported: Decimal
    margin: Decimal
    posted: Decimal


type _Finding = Literal["explained", "open", "different"]
type _Pairs = dict[str, tuple[_Listed, _Listed]]
type _Ends = dict[str, Decimal]


@dataclass(frozen=True)
class _Ledger:
    """Each asset's balance around its postings, each trade posting and all assets."""

    opening: _Ends
    closing: _Ends
    moved: dict[tuple[str, str], _Moved]
    posted: dict[str, _Listed]


class _RefusedError(Exception):
    """The evidence leaves a name, a total or a rounding rule open."""


def _require(proven: bool, reason: str) -> None:
    """Refuse an unproven condition with a stable reason."""
    if not proven:
        raise _RefusedError(reason)


def _field(row: JsonValue, name: str, reason: str) -> JsonValue:
    """Read a field of a native row, which has to be an object."""
    if not isinstance(row, dict):
        raise _RefusedError(reason)
    return row.get(name)


def _amount(value: JsonValue, reason: str, pattern: re.Pattern[str] = _AMOUNT) -> str:
    """Accept only a plain decimal text. A JSON number has already lost its digits."""
    if not isinstance(value, str) or len(value) > _MAX_TEXT or pattern.fullmatch(value) is None:
        raise _RefusedError(reason)
    return value


def _decimals(text: str) -> int:
    """Count the digits after the decimal point."""
    return len(text.partition(".")[2])


def _listed(code: JsonValue, assets: Mapping[str, JsonValue]) -> _Listed:
    """Find a raw code in Kraken's asset list and require an ordinary currency."""
    if not isinstance(code, str) or code not in assets:
        raise _RefusedError("unknown_asset")
    row = assets[code]
    _require(_field(row, "aclass", "invalid_asset_list") == _CURRENCY, "unsupported_asset_class")
    decimals = str(_field(row, "decimals", "invalid_asset_list"))
    _require(
        _DECIMALS.fullmatch(decimals) is not None and int(decimals) <= _MAX_DECIMALS,
        "invalid_asset_list",
    )
    short_name = _field(row, "altname", "invalid_asset_list")
    return _Listed(CashAsset(_STREAM, _CURRENCY, code), short_name, int(decimals))


def _total(value: JsonValue, listed: _Listed) -> str:
    """Accept a total that is no finer than the balances Kraken keeps."""
    total = _amount(value, "invalid_balance")
    _require(_decimals(total) <= listed.decimals, "balance_scale_mismatch")
    return total


def _zero_amount(value: JsonValue) -> bool:
    """Tell whether a field is plain unsigned decimal text equal to zero."""
    return (
        isinstance(value, str)
        and len(value) <= _MAX_TEXT
        and _AMOUNT.fullmatch(value) is not None
        and _decimals(value) <= _MAX_DECIMALS
        and Decimal(value) == 0
    )


def _unlisted_zero_balance(code: str, row: JsonValue, assets: Mapping[str, JsonValue]) -> bool:
    """Treat a row not in the asset catalogue as absent only when balance, hold and credit are zero."""
    if not code or code != code.strip() or code in assets:
        return False
    _require(
        isinstance(row, dict)
        and _REQUIRED_BALANCE_FIELDS <= row.keys() <= _BALANCE_FIELDS
        and all(_zero_amount(value) for value in row.values()),
        "unknown_asset",
    )
    return True


def _balance(code: str, row: JsonValue, assets: Mapping[str, JsonValue]) -> CashBalance:
    """Read one total including its reserved part, and refuse a line of credit."""
    listed = _listed(code, assets)
    total = _total(_field(row, "balance", "invalid_balance"), listed)
    for field in ("credit", "credit_used"):
        if isinstance(row, dict) and field in row:
            credit = Decimal(_amount(row[field], "invalid_balance"))
            _require(credit == 0, "credit_line_unsupported")
    return CashBalance(listed.asset, total)


def read_cash_balances(
    native_balances: Mapping[str, JsonValue], native_assets: Mapping[str, JsonValue]
) -> CashBalanceResult:
    """Read the totals of Kraken's extended balance reply without losing a digit.

    An asset not in the asset catalogue counts as absent when its total,
    reserved hold and any reported credit fields are plain decimal zeros.

    Args:
        native_balances: Rows of the reply by raw code, as Kraken sent them.
        native_assets: Rows of the asset catalogue by raw code.

    Returns:
        One total for each raw code in the asset catalogue, sorted by code, or a refusal reason.
    """
    try:
        _require(bool(native_balances), "missing_inventory")
        rows = sorted(native_balances.items())
        balances = tuple(
            _balance(code, row, native_assets)
            for code, row in rows
            if not _unlisted_zero_balance(code, row, native_assets)
        )
        _require(bool(balances), "missing_inventory")
        return CashBalanceResult(balances, None)
    except _RefusedError as exc:
        return CashBalanceResult((), str(exc))


def _pair(instrument: str, request: CashAssetRequest) -> tuple[_Listed, _Listed]:
    """Take both raw codes of an instrument from Kraken's pair list."""
    row = request.native_pairs.get(instrument)
    for field in ("aclass_base", "aclass_quote"):
        _require(_field(row, field, "unknown_pair") == _CURRENCY, "unsupported_asset_class")
    base, quote = (
        _listed(_field(row, field, "unknown_pair"), request.native_assets)
        for field in ("base", "quote")
    )
    return base, quote


def _names(pairs: _Pairs) -> dict[str, _Listed]:
    """Give each of Snapper's asset names one raw code, and refuse a row of another pair."""
    names: dict[str, _Listed] = {}
    for instrument, pair in pairs.items():
        parts = instrument.split("-")
        _require(len(parts) == len(pair) and all(parts), "invalid_instrument")
        for name, listed in zip(parts, pair, strict=True):
            _require(listed.short_name == _SHORT_NAMES.get(name, name), "pair_name_mismatch")
            _require(names.setdefault(name, listed) == listed, "ambiguous_asset_name")
    return names


def _finding(legs: Sequence[_Leg]) -> _Finding:
    """Compare one posting with the sum of its fills' possible rounded amounts."""
    first = legs[0]
    unit = Decimal(1).scaleb(-first.listed.decimals)
    if first.posted == sum(leg.reported.quantize(unit, rounding=ROUND_HALF_UP) for leg in legs):
        return "explained"
    down, up = ROUND_FLOOR, ROUND_CEILING
    if first.listed.asset.asset in _NEAREST:
        down, up = ROUND_HALF_DOWN, ROUND_HALF_UP
    lowest = sum((leg.reported - leg.margin).quantize(unit, rounding=down) for leg in legs)
    highest = sum((leg.reported + leg.margin).quantize(unit, rounding=up) for leg in legs)
    return "open" if lowest <= first.posted <= highest else "different"


def _legs(
    row: CashExecutionText,
    pair: tuple[_Listed, _Listed],
    names: dict[str, _Listed],
    ledger: _Ledger,
    aggregate: str | None,
) -> Iterator[tuple[str, _Leg]]:
    """Put the quantity, the cost and both fees of a trade beside their postings.

    Amounts count in the direction in which the trade moves them, so a posting in the
    other direction is negative. A trade without its postings has no legs. The
    comparison refuses it, unless it is a trade with leverage, which never has them.
    """
    _require(row.side in ("buy", "sell"), "invalid_side")
    if row.refid is None:
        raise _RefusedError("missing_trade_refid")
    charged = names.get(row.fee_asset)
    if charged is None or charged not in pair:
        raise _RefusedError("unsupported_fee_asset")
    texts = (row.size_decimal, row.counter_amount_decimal, row.fee_decimal)
    size, cost, fee = (Decimal(_amount(text, "missing_execution_text")) for text in texts)
    direction = 1 if row.side == "buy" else -1
    exact = Decimal(0)
    for listed, reported, margin, sign in (
        (pair[0], size, exact, direction),
        (pair[1], cost, _REPORT_UNIT, -direction),
    ):
        moved = ledger.moved.get((aggregate or row.refid, listed.asset.asset))
        if moved is not None:
            yield "amount", _Leg(listed, reported, margin, sign * moved.amount)
            if listed == charged:
                yield "fee", _Leg(listed, fee, _REPORT_UNIT, moved.fee)
            else:
                yield "fee", _Leg(listed, Decimal(0), exact, moved.fee)


def _rounding_findings(
    request: CashAssetRequest, pairs: _Pairs, names: dict[str, _Listed], ledger: _Ledger
) -> set[_Finding]:
    """Check individual and consolidated cash postings using the same rounding bounds."""
    aliases = {
        member: group.aggregate_refid
        for group in request.trade_groups
        for member in group.member_refids
    }
    grouped: dict[tuple[str, CashAsset, str], list[_Leg]] = {}
    findings: set[_Finding] = set()
    for row in request.executions:
        aggregate = aliases.get(row.refid) if row.refid is not None else None
        for kind, leg in _legs(row, pairs[row.instrument], names, ledger, aggregate):
            if aggregate is None:
                findings.add(_finding((leg,)))
            else:
                grouped.setdefault((aggregate, leg.listed.asset, kind), []).append(leg)
    findings.update(_finding(legs) for legs in grouped.values())
    return findings


def _read_ledger(request: CashAssetRequest) -> _Ledger:
    """Read what every Spot posting moved and the balances before the first and after the last."""
    ledger = _Ledger({}, {}, {}, {})
    totals = {balance.asset.asset: balance.total_text for balance in request.opening_balances}
    spot_postings = [
        row
        for row in request.postings
        if not is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass)
    ]
    for row in order_postings(spot_postings, totals):
        _require(row.aclass == _CURRENCY, "unsupported_asset_class")
        listed = _listed(row.asset, request.native_assets)
        ledger.posted[row.asset] = listed
        texts = tuple(
            _amount(text, "invalid_posting", _SIGNED_AMOUNT)
            for text in (row.amount_text, row.fee_text, row.balance_text)
        )
        _require({_decimals(text) for text in texts} == {listed.decimals}, "posting_scale_mismatch")
        amount, fee, balance = map(Decimal, texts)
        ledger.opening.setdefault(row.asset, balance - amount + fee)
        ledger.closing[row.asset] = balance
        if row.ledger_type == "trade":
            ledger.moved[row.refid, row.asset] = _Moved(amount, fee)
    return ledger


def _totals(
    balances: tuple[CashBalance, ...], assets: Mapping[str, JsonValue]
) -> dict[str, CashBalance]:
    """Index one inventory by raw code and check it against Kraken's list."""
    totals = {balance.asset.asset: balance for balance in balances}
    _require(bool(totals), "missing_inventory")
    _require(len(totals) == len(balances), "duplicate_balance")
    for code, balance in totals.items():
        listed = _listed(code, assets)
        _require(balance.asset == listed.asset, "invalid_balance")
        _total(balance.total_text, listed)
    return totals


def _completed(
    totals: dict[str, CashBalance], other: dict[str, CashBalance], ledger: _Ends
) -> tuple[CashBalance, ...]:
    """Add a zero for an asset that this reply omits, if the ledger shows it was empty.

    An asset without postings has to be empty in the other reply as well.
    """
    completed = dict(totals)
    for code in (other.keys() | ledger.keys()) - totals.keys():
        proven = ledger[code] if code in ledger else Decimal(other[code].total_text)
        _require(proven == 0, "inventory_coverage")
        completed[code] = CashBalance(CashAsset(_STREAM, _CURRENCY, code), "0")
    return tuple(completed[code] for code in sorted(completed))


def _prepare(request: CashAssetRequest) -> CashAssetEvidence:
    """Settle every name, total and rounding rule of the interval."""
    instruments = sorted({row.instrument for row in request.executions})
    pairs = {instrument: _pair(instrument, request) for instrument in instruments}
    names = _names(pairs)
    ledger = _read_ledger(request)
    findings = _rounding_findings(request, pairs, names, ledger)
    _require("open" not in findings or "different" in findings, "rounding_unproven")
    opening = _totals(request.opening_balances, request.native_assets)
    closing = _totals(request.closing_balances, request.native_assets)
    completed = _completed(opening, closing, ledger.opening)
    traded = {listed.asset.asset: listed for pair in pairs.values() for listed in pair}
    return CashAssetEvidence(
        instrument_assets={name: (pair[0].asset, pair[1].asset) for name, pair in pairs.items()},
        fee_assets={name: listed.asset for name, listed in names.items()},
        posting_streams={
            (balance.asset.aclass, balance.asset.asset): balance.asset.stream
            for balance in completed
        },
        posting_rules=tuple(
            CashHalfUpPolicy(listed.asset, listed.decimals, listed.decimals)
            for _, listed in sorted((traded | ledger.posted).items())
        ),
        opening_balances=completed,
        closing_balances=_completed(closing, opening, ledger.closing),
    )


def prepare_cash_assets(request: CashAssetRequest) -> CashAssetResult:
    """Name the assets of an interval and check how their amounts were rounded.

    The rules say half up. For trades without leverage they hold for the given executions
    only, because only these were checked against their postings. A trade with leverage has
    no postings of its quantity and its cost. ``margin_round_trips`` checks what it has.

    Args:
        request: Both inventories, all movements between them and Kraken's lists.

    Returns:
        The evidence for the cash certificate, or the first reason for a refusal.
    """
    try:
        with localcontext(Context(prec=_PRECISION)):
            return CashAssetResult(_prepare(request), None)
    except _RefusedError as exc:
        return CashAssetResult(None, str(exc))
