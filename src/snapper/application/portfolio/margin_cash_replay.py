"""Compare the cash part of two certified Kraken Spot cuts for a margin account.

This is an offline comparison, not a certificate issuer or an account verdict.
The caller proves complete inventory, source identity, order, freshness and
scope before selecting versions. Raw ledger postings, local executions and
venue balances come from three independent sources. A cut describes only its
own time. No result validates history before the opening certificate.
"""

import re
from dataclasses import dataclass
from decimal import ROUND_HALF_UP
from decimal import Context
from decimal import Decimal
from decimal import Inexact
from decimal import localcontext
from typing import Literal

from snapper.data.venue_ledger_store import VenueLedgerEntryRecord


@dataclass(frozen=True)
class CashAsset:
    """One proven balance stream, retaining the venue's raw class and asset code."""

    stream: str
    aclass: str
    asset: str


@dataclass(frozen=True)
class CashBalance:
    """An independently witnessed total, including any reserved amount."""

    asset: CashAsset
    total_text: str


@dataclass(frozen=True)
class CashCut:
    """A complete, independently certified instant for a live Kraken account.

    Time is exact Unix seconds. Certification covers the local execution prefix,
    sealed ledger membership and this inventory. Flat means confirmed absence of
    open margin, outstanding liabilities and unresolved trading activity.
    """

    wallet_public_id: str
    account_scope: str
    certificate_id: str
    time_text: str
    source_watermark: int
    balances: tuple[CashBalance, ...]
    certified: bool
    flat_confirmed: bool


@dataclass(frozen=True)
class CashHalfUpPolicy:
    """Proven half-up posting rules for one balance stream throughout a range.

    The certifier must establish both scales and rounding modes independently
    of the compared postings. Omit a rule if either field is unproven, uses
    another mode or changes during the interval.
    """

    asset: CashAsset
    amount_decimals: int
    fee_decimals: int


@dataclass(frozen=True)
class CashRange:
    """Certified ordered ledger membership after the anchor through the closing cut.

    The caller must independently verify completeness, local fill ownership and
    the absence of margin throughout the interval, including closed positions.
    """

    anchor_certificate_id: str
    current_certificate_id: str
    venue_ledger_ids: tuple[str, ...]
    certified: bool
    margin_free: bool
    posting_rules: tuple[CashHalfUpPolicy, ...] = ()


@dataclass(frozen=True)
class CashPosting:
    """One selected native posting with its certified stream assignment."""

    stream: str
    entry: VenueLedgerEntryRecord


@dataclass(frozen=True)
class CashFill:
    """Local execution, with exact cost and a proven Kraken trade reference.

    Amounts must be native decimal text, not converted from legacy floats.
    Mapping to raw venue assets is supplied by the certification layer.
    """

    wallet_public_id: str
    scope_sequence: int
    refid: str
    base: CashAsset
    quote: CashAsset
    side: Literal["buy", "sell"]
    size_text: str
    counter_amount_text: str
    fee_text: str
    fee_asset: CashAsset
    leverage: int | None = None


@dataclass(frozen=True)
class CashReplay:
    """Independent evidence supplied to the cash comparison."""

    anchor: CashCut | None
    current: CashCut
    interval: CashRange
    postings: tuple[CashPosting, ...]
    fills: tuple[CashFill, ...]


@dataclass(frozen=True)
class CashComparison:
    """Independent closing totals for a single stream, without currency conversion."""

    asset: CashAsset
    expected: Decimal
    ledger: Decimal
    actual: Decimal


@dataclass(frozen=True)
class CashResult:
    """Cash comparison since the certified opening cut, with no write authority."""

    status: Literal["matched", "mismatched", "incomplete"]
    reason: str | None
    comparisons: tuple[CashComparison, ...] = ()


@dataclass(frozen=True)
class _Leg:
    """One signed gross movement, with any posted fee in the same asset."""

    amount: Decimal
    fee: Decimal


type _Legs = dict[tuple[str, CashAsset], _Leg]
type _Balances = dict[CashAsset, Decimal]


class _IncompleteError(Exception):
    """Evidence cannot support a comparison for the selected interval."""


def _require(proven: bool, reason: str) -> None:
    """Refuse an unproven condition without exposing account or trade identifiers."""
    if not proven:
        raise _IncompleteError(reason)


def _identity(*parts: str) -> None:
    """Reject missing or ambiguous keys without changing native spelling."""
    for part in parts:
        _require(isinstance(part, str) and bool(part) and part == part.strip(), "invalid_identity")


def _number(text: str) -> Decimal:
    """Read plain decimal lexemes bounded by the stored ledger field width."""
    _require(
        isinstance(text, str)
        and len(text) <= 64
        and re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", text) is not None,
        "invalid_decimal",
    )
    return Decimal(text)


def _inventory(cut: CashCut) -> _Balances:
    """Require one explicit, nonnegative total per proven stream and raw asset."""
    _identity(cut.wallet_public_id, cut.account_scope, cut.certificate_id)
    _require(cut.certified is True, "uncertified_cut")
    _require(cut.flat_confirmed is True, "margin_not_excluded")
    _require(type(cut.source_watermark) is int and cut.source_watermark >= 0, "invalid_watermark")
    totals: _Balances = {}
    for balance in cut.balances:
        key = balance.asset
        _identity(key.stream, key.aclass, key.asset)
        _require(key.aclass == "currency", "unsupported_asset_class")
        _require(key not in totals, "duplicate_balance")
        total = _number(balance.total_text)
        _require(total >= 0, "negative_balance")
        totals[key] = total
    _require(bool(totals), "missing_inventory")
    return totals


def _check_range(anchor: CashCut, current: CashCut, interval: CashRange) -> None:
    """Bind the independent source and local evidence to exactly these two cuts."""
    _require(
        anchor.wallet_public_id == current.wallet_public_id
        and anchor.account_scope == current.account_scope,
        "account_scope_mismatch",
    )
    _require(
        interval.certified is True
        and interval.anchor_certificate_id == anchor.certificate_id
        and interval.current_certificate_id == current.certificate_id
        and anchor.certificate_id != current.certificate_id,
        "uncertified_range",
    )
    _require(interval.margin_free is True, "margin_not_excluded")
    _require(0 <= _number(anchor.time_text) < _number(current.time_text), "invalid_cut_order")


def _posting_rules(interval: CashRange) -> dict[CashAsset, CashHalfUpPolicy]:
    """Require one unambiguous policy within the width of a native decimal field."""
    rules: dict[CashAsset, CashHalfUpPolicy] = {}
    for rule in interval.posting_rules:
        _require(rule.asset not in rules, "duplicate_posting_rule")
        for scale in (rule.amount_decimals, rule.fee_decimals):
            _require(type(scale) is int and 0 <= scale <= 62, "invalid_posting_precision")
        rules[rule.asset] = rule
    return rules


def _posted(value: Decimal, decimals: int) -> Decimal:
    """Round a local magnitude once, leaving the exact ledger arithmetic untouched."""
    quantum = Decimal(1).scaleb(-decimals)
    return value.quantize(quantum, rounding=ROUND_HALF_UP, context=Context(prec=160))


def _add_fill(legs: _Legs, fill: CashFill, rules: dict[CashAsset, CashHalfUpPolicy]) -> None:
    """Derive two expected ledger legs from a single cash execution, fee once."""
    _identity(fill.refid)
    _require(fill.leverage is None, "margin_execution")
    _require(fill.side in ("buy", "sell"), "invalid_side")
    _require(fill.base.asset != fill.quote.asset, "invalid_pair")
    _require(fill.fee_asset in (fill.base, fill.quote), "unsupported_fee_asset")
    size, cost, fee = (
        _number(fill.size_text),
        _number(fill.counter_amount_text),
        _number(fill.fee_text),
    )
    _require(size > 0 and cost > 0 and fee >= 0, "invalid_fill")
    direction = 1 if fill.side == "buy" else -1
    for asset, gross, sign in ((fill.base, size, direction), (fill.quote, cost, -direction)):
        _require(asset in rules, "missing_posting_rule")
        rule = rules[asset]
        amount = _posted(gross, rule.amount_decimals)
        _require(amount > 0, "zero_posted_amount")
        charge = _posted(fee, rule.fee_decimals) if asset == fill.fee_asset else Decimal(0)
        legs[fill.refid, asset] = _Leg(sign * amount, charge)


def _local_legs(anchor: CashCut, replay: CashReplay) -> _Legs:
    """Cover every local sequence exactly once with distinct venue trade identities."""
    count = replay.current.source_watermark - anchor.source_watermark
    _require(count == len(replay.fills), "missing_executions")
    rules = _posting_rules(replay.interval)
    seen: set[str] = set()
    legs: _Legs = {}
    for sequence, fill in enumerate(replay.fills, start=anchor.source_watermark + 1):
        _require(fill.wallet_public_id == anchor.wallet_public_id, "foreign_fill")
        _require(
            type(fill.scope_sequence) is int and fill.scope_sequence == sequence, "execution_gap"
        )
        _require(fill.refid not in seen, "duplicate_execution")
        seen.add(fill.refid)
        _add_fill(legs, fill, rules)
    return legs


def _native_key(posting: CashPosting, wallet: str) -> CashAsset:
    """Reject foreign postings and movements without a supported cash-trade policy."""
    row = posting.entry
    _identity(row.venue_ledger_id, row.refid, posting.stream, row.aclass, row.asset)
    _require(
        row.wallet_public_id == wallet and row.exchange == "kraken" and row.mode == "live",
        "foreign_posting",
    )
    _require(row.ledger_type == "trade" and row.subtype == "tradespot", "unsupported_posting")
    return CashAsset(posting.stream, row.aclass, row.asset)


def _apply_posting(row: VenueLedgerEntryRecord, asset: CashAsset, ledger: _Balances) -> _Leg:
    """Verify running venue balances before comparing against local fills."""
    _require(asset in ledger, "unknown_balance_stream")
    leg = _Leg(_number(row.amount_text), _number(row.fee_text))
    _require(leg.fee >= 0, "unsupported_fee")
    after = ledger[asset] + leg.amount - leg.fee
    _require(after == _number(row.balance_text), "native_balance_chain_break")
    _require(after >= 0, "negative_balance")
    ledger[asset] = after
    return leg


def _native_legs(replay: CashReplay, anchor: CashCut, ledger: _Balances) -> _Legs:
    """Replay the certified ordered manifest without sorting or silently deduplicating."""
    ids = tuple(p.entry.venue_ledger_id for p in replay.postings)
    _require(
        ids == replay.interval.venue_ledger_ids and len(set(ids)) == len(ids), "invalid_manifest"
    )
    start, end = _number(anchor.time_text), _number(replay.current.time_text)
    last = start
    last_by_asset: dict[CashAsset, Decimal] = {}
    trade_times: dict[str, Decimal] = {}
    legs: _Legs = {}
    for posting in replay.postings:
        row = posting.entry
        asset = _native_key(posting, anchor.wallet_public_id)
        stamp = _number(row.ledger_time_text)
        _require(
            last <= stamp <= end and stamp > last_by_asset.get(asset, start),
            "native_ordering_unproven",
        )
        last = last_by_asset[asset] = stamp
        key = row.refid, asset
        _require(key not in legs, "ambiguous_trade_legs")
        _require(trade_times.setdefault(row.refid, stamp) == stamp, "split_trade_time")
        legs[key] = _apply_posting(row, asset, ledger)
    return legs


def _compare(replay: CashReplay) -> CashResult:
    """Keep local economic differences visible even when the totals cancel out."""
    anchor = replay.anchor
    if anchor is None:
        raise _IncompleteError("missing_anchor")
    expected = _inventory(anchor)
    actual = _inventory(replay.current)
    _check_range(anchor, replay.current, replay.interval)
    _require(expected.keys() == actual.keys(), "inventory_coverage")
    ledger = expected.copy()
    local = _local_legs(anchor, replay)
    native = _native_legs(replay, anchor, ledger)
    _require(local.keys() == native.keys(), "unattributed_trade_legs")
    for (_, asset), leg in local.items():
        expected[asset] += leg.amount - leg.fee
    comparisons = tuple(CashComparison(k, expected[k], ledger[k], actual[k]) for k in expected)
    if local != native:
        return CashResult("mismatched", "execution_ledger_mismatch", comparisons)
    if expected != actual:
        return CashResult("mismatched", "closing_balance_mismatch", comparisons)
    return CashResult("matched", None, comparisons)


def evaluate_cash_replay(replay: CashReplay) -> CashResult:
    """Check a certified cash-only interval of a margin-enabled Kraken Spot account.

    Args:
        replay: Complete ordered evidence for the interval after the opening cut
            up to and including the current cut. Explicit zero totals are required
            for inactive assets. Both cuts must cover the same inventory.
            Each amount has at most 64 digits. The 160-digit local context covers
            the full integer and fractional ranges plus carries across the batch.

    Returns:
        An exact cash comparison or a refusal. Only the plain two-leg cash trade
        case (trade/tradespot) is supported. A flat closing snapshot cannot clear a margin event.
    """
    try:
        with localcontext(Context(prec=160, traps=[Inexact])):
            return _compare(replay)
    except _IncompleteError as exc:
        return CashResult("incomplete", str(exc))
