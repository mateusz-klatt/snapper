"""Raw asset codes, exact totals and rounding rules for the Kraken cash comparison.

The comparison follows every posting under Kraken's own code, such as ``ZEUR``,
and has to know how Kraken rounded it. Codes, classes and decimals come from
Kraken's asset and pair lists. How a value is rounded comes from recorded trades,
and only as far as these show it. This module reads and writes nothing.

Kraken posts euros with four decimals, but reports the cost and the fee of a trade
with more. No published rule says what happens to a value exactly between two units.
Recorded trades answer it in part:

- A purchase for 4.88145 EUR was posted as 4.8815, so half a unit is rounded up.
- A sale for 4.87995 EUR was posted as 4.8800. Half up and half even both give that.
- Ten fees went to the nearest unit. None of them is known to lie exactly on a half.

A value is accepted only if every rule that is still possible gives the same posting.
Kraken reports a cost with eight decimals. If it rounded this cost onto a half itself,
it looks like an exact half.

Sources:
    https://docs.kraken.com/api-reference/market-data/get-asset-info
    https://support.kraken.com/articles/201988998-decimal-precision-for-api-calculations
"""

import re
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_DOWN
from decimal import ROUND_HALF_DOWN
from decimal import ROUND_HALF_EVEN
from decimal import ROUND_HALF_UP
from decimal import ROUND_UP
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from typing import Protocol

from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.core.json_types import JsonValue
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_STREAM = "spot"
_CURRENCY = "currency"
_AMOUNT = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_SIGNED_AMOUNT = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_DECIMALS = re.compile(r"[0-9]{1,2}")
_MAX_TEXT = 64
_MAX_DECIMALS = 62
_PRECISION = 160


@dataclass(frozen=True)
class _Rounding:
    """Rounding modes that the evidence leaves possible for a cost and for its fee.

    If the named modes agree on a posting, half up gives the same one.
    """

    paid: tuple[str, ...]
    received: tuple[str, ...]
    fee: tuple[str, ...]


_ANY = (ROUND_DOWN, ROUND_UP)
"""No evidence. These two agree only if there is nothing to round."""
_NEAREST = (ROUND_HALF_DOWN, ROUND_HALF_UP)
"""The nearest unit, with no evidence about a value exactly halfway."""
_NOT_RECORDED = _Rounding(paid=_ANY, received=_ANY, fee=_ANY)
_RECORDED: dict[tuple[str, int], _Rounding] = {
    ("ZEUR", 4): _Rounding(
        paid=(ROUND_HALF_UP,), received=(ROUND_HALF_EVEN, ROUND_HALF_UP), fee=_NEAREST
    )
}
"""Evidence by the raw code of the cost and by the decimals Kraken kept at that time."""


class CashExecutionText(Protocol):
    """The parts of a local execution that name its assets and hold its exact amounts."""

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
    the closing one. Postings keep their proven order.
    """

    native_assets: Mapping[str, JsonValue]
    native_pairs: Mapping[str, JsonValue]
    opening_balances: tuple[CashBalance, ...]
    closing_balances: tuple[CashBalance, ...]
    executions: Sequence[CashExecutionText]
    postings: Sequence[VenueLedgerEntryRecord]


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
    """One currency with the number of decimals that Kraken keeps for it."""

    asset: CashAsset
    decimals: int


type _Pairs = dict[str, tuple[_Listed, _Listed]]
type _Ends = dict[str, Decimal]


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
    if (
        not isinstance(value, str)
        or len(value) > _MAX_TEXT
        or pattern.fullmatch(value) is None
        or _decimals(value) > _MAX_DECIMALS
    ):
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
    return _Listed(CashAsset(_STREAM, _CURRENCY, code), int(decimals))


def _total(value: JsonValue, listed: _Listed) -> str:
    """Accept a total that is no finer than the balances Kraken keeps."""
    total = _amount(value, "invalid_balance")
    _require(_decimals(total) <= listed.decimals, "balance_scale_mismatch")
    return total


def _balance(code: str, row: JsonValue, assets: Mapping[str, JsonValue]) -> CashBalance:
    """Read one total including its reserved part, and refuse a line of credit."""
    listed = _listed(code, assets)
    for field in ("credit", "credit_used"):
        credit = _field(row, field, "invalid_balance")
        _require(
            credit is None or Decimal(_amount(credit, "invalid_balance")) == 0,
            "credit_line_unsupported",
        )
    return CashBalance(listed.asset, _total(_field(row, "balance", "invalid_balance"), listed))


def read_cash_balances(
    native_balances: Mapping[str, JsonValue], native_assets: Mapping[str, JsonValue]
) -> CashBalanceResult:
    """Read the totals of Kraken's extended balance reply without losing a digit.

    Args:
        native_balances: Rows of the reply by raw code, as Kraken sent them.
        native_assets: Rows of Kraken's asset list by raw code.

    Returns:
        One total for each raw code, sorted by code, or the reason for a refusal.
    """
    try:
        _require(bool(native_balances), "missing_inventory")
        rows = sorted(native_balances.items())
        return CashBalanceResult(
            tuple(_balance(code, row, native_assets) for code, row in rows), None
        )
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
    """Give each of Snapper's asset names one raw code, or refuse."""
    names: dict[str, _Listed] = {}
    for instrument, pair in pairs.items():
        parts = instrument.split("-")
        _require(len(parts) == len(pair) and all(parts), "invalid_instrument")
        for name, listed in zip(parts, pair, strict=True):
            _require(names.setdefault(name, listed) == listed, "ambiguous_asset_name")
    return names


def _check_rounding(text: str | None, listed: _Listed, modes: tuple[str, ...]) -> None:
    """Require the same posting from every rounding mode that is still possible."""
    value = Decimal(_amount(text, "missing_execution_text"))
    unit = Decimal(1).scaleb(-listed.decimals)
    postings = {value.quantize(unit, rounding=mode) for mode in modes}
    _require(len(postings) == 1, "rounding_unproven")


def _check_execution(row: CashExecutionText, pairs: _Pairs, names: dict[str, _Listed]) -> None:
    """Check the quantity, the cost and the fee of one execution.

    The recorded trades show the rounding of costs and of fees in the same asset.
    A quantity and a fee in the traded asset are accepted only without extra digits.
    """
    base, quote = pairs[row.instrument]
    _require(row.side in ("buy", "sell"), "invalid_side")
    recorded = _RECORDED.get((quote.asset.asset, quote.decimals), _NOT_RECORDED)
    cost_modes = recorded.paid if row.side == "buy" else recorded.received
    _check_rounding(row.size_decimal, base, _ANY)
    _check_rounding(row.counter_amount_decimal, quote, cost_modes)
    fee_asset = names.get(row.fee_asset)
    if fee_asset == quote:
        _check_rounding(row.fee_decimal, quote, recorded.fee)
    elif fee_asset == base:
        _check_rounding(row.fee_decimal, base, _ANY)
    else:
        raise _RefusedError("unsupported_fee_asset")


def _ledger_ends(request: CashAssetRequest) -> tuple[_Ends, _Ends]:
    """Read each asset's balance before its first posting and after its last one."""
    opening: _Ends = {}
    closing: _Ends = {}
    for row in request.postings:
        _require(row.aclass == _CURRENCY, "unsupported_asset_class")
        listed = _listed(row.asset, request.native_assets)
        amount, fee, balance = (
            _amount(text, "invalid_posting", _SIGNED_AMOUNT)
            for text in (row.amount_text, row.fee_text, row.balance_text)
        )
        _require(
            {_decimals(text) for text in (amount, fee, balance)} == {listed.decimals},
            "posting_scale_mismatch",
        )
        opening.setdefault(row.asset, Decimal(balance) - Decimal(amount) + Decimal(fee))
        closing[row.asset] = Decimal(balance)
    return opening, closing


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
    for row in request.executions:
        _check_execution(row, pairs, names)
    ledger_opening, ledger_closing = _ledger_ends(request)
    opening = _totals(request.opening_balances, request.native_assets)
    closing = _totals(request.closing_balances, request.native_assets)
    completed = _completed(opening, closing, ledger_opening)
    traded = sorted({listed for pair in pairs.values() for listed in pair}, key=_code)
    return CashAssetEvidence(
        instrument_assets={name: (pair[0].asset, pair[1].asset) for name, pair in pairs.items()},
        fee_assets={name: listed.asset for name, listed in names.items()},
        posting_streams={
            (balance.asset.aclass, balance.asset.asset): balance.asset.stream
            for balance in completed
        },
        posting_rules=tuple(
            CashHalfUpPolicy(listed.asset, listed.decimals, listed.decimals) for listed in traded
        ),
        opening_balances=completed,
        closing_balances=_completed(closing, opening, ledger_closing),
    )


def _code(listed: _Listed) -> str:
    """Sort currencies by their raw code."""
    return listed.asset.asset


def prepare_cash_assets(request: CashAssetRequest) -> CashAssetResult:
    """Name the assets of an interval and prove how their amounts were rounded.

    The rules say half up. They hold for the given executions only, because these
    were checked against every other mode that the evidence leaves possible.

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
