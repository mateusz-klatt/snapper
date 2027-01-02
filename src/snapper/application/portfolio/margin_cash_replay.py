"""Compare the balances of two certified Kraken Spot cuts for a margin account.

A trade without leverage moves both assets of its pair. A trade with leverage
only moves its fee, its result and what Kraken took to pay for them. It has to
be opened and closed between the cuts. Certified consolidated fills share one
native settlement event.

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

from snapper.application.portfolio.margin_round_trips import LEVERAGE_TYPES
from snapper.application.portfolio.margin_round_trips import LeveragedTrade
from snapper.application.portfolio.margin_round_trips import RoundTripRequest
from snapper.application.portfolio.margin_round_trips import evaluate_round_trips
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

    The caller must independently verify completeness and local fill ownership.
    ``margin_free`` says that no position with leverage was open at any time in
    between. Any trace of one is then refused. ``leverage_proven`` says that the
    leverage of every fill comes from its stored order. Trades with leverage are
    then compared too.
    """

    anchor_certificate_id: str
    current_certificate_id: str
    venue_ledger_ids: tuple[str, ...]
    certified: bool
    margin_free: bool
    posting_rules: tuple[CashHalfUpPolicy, ...] = ()
    leverage_proven: bool = False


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
class CashTradeGroup:
    """Certified native ledger reference and its exact local and ledger membership."""

    aggregate_refid: str
    member_refids: tuple[str, ...]
    ledger_ids: tuple[str, ...]
    trade_time: Decimal | None = None


@dataclass(frozen=True)
class CashReplay:
    """Independent evidence supplied to the cash comparison."""

    anchor: CashCut | None
    current: CashCut
    interval: CashRange
    postings: tuple[CashPosting, ...]
    fills: tuple[CashFill, ...]
    trade_groups: tuple[CashTradeGroup, ...] = ()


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


def _number_with_reason(text: str, reason: str) -> Decimal:
    """Read plain decimal lexemes bounded by the stored ledger field width."""
    _require(
        isinstance(text, str)
        and len(text) <= 64
        and re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", text) is not None,
        reason,
    )
    return Decimal(text)


def _number(text: str) -> Decimal:
    """Read plain decimal lexemes bounded by the stored ledger field width."""
    return _number_with_reason(text, "invalid_decimal")


def _nonnegative_time(text: str, reason: str) -> Decimal:
    """Read an exact nonnegative ledger timestamp string matching comparison."""
    _require(
        isinstance(text, str)
        and len(text) <= 64
        and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text) is not None,
        reason,
    )
    return Decimal(text)


def _try_nonnegative_time(text: str) -> Decimal | None:
    """Return parsed nonnegative ledger time or None when malformed."""
    if (
        isinstance(text, str)
        and len(text) <= 64
        and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text) is not None
    ):
        return Decimal(text)
    return None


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
    _require(
        interval.margin_free is True or interval.leverage_proven is True, "margin_not_excluded"
    )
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


def _fill_amounts(fill: CashFill, margin_free: bool) -> tuple[Decimal, Decimal, Decimal]:
    """Read size, cost and fee of a fill, which names its fee in an asset of the pair.

    With leverage that is always the second one, whatever Kraken took for it.
    """
    _identity(fill.refid)
    charged = [fill.quote]
    if fill.leverage is None:
        charged.append(fill.base)
    else:
        _require(
            margin_free is not True and type(fill.leverage) is int and fill.leverage >= 2,
            "margin_execution",
        )
    _require(fill.side in ("buy", "sell"), "invalid_side")
    _require(fill.base.asset != fill.quote.asset, "invalid_pair")
    _require(fill.fee_asset in charged, "unsupported_fee_asset")
    size, cost, fee = (
        _number(fill.size_text),
        _number(fill.counter_amount_text),
        _number(fill.fee_text),
    )
    _require(size > 0 and cost > 0 and fee >= 0, "invalid_fill")
    return size, cost, fee


def _add_cash_fill(
    legs: _Legs,
    fill: CashFill,
    rules: dict[CashAsset, CashHalfUpPolicy],
    amounts: tuple[Decimal, Decimal, Decimal],
    refid: str,
) -> None:
    """Round each fill's legs before accumulating them under its proven ledger reference."""
    size, cost, fee = amounts
    direction = 1 if fill.side == "buy" else -1
    for asset, gross, sign in ((fill.base, size, direction), (fill.quote, cost, -direction)):
        _require(asset in rules, "missing_posting_rule")
        rule = rules[asset]
        amount = _posted(gross, rule.amount_decimals)
        _require(amount > 0 or refid != fill.refid, "zero_posted_amount")
        charge = _posted(fee, rule.fee_decimals) if asset == fill.fee_asset else Decimal(0)
        previous = legs.get((refid, asset), _Leg(Decimal(0), Decimal(0)))
        legs[refid, asset] = _Leg(previous.amount + sign * amount, previous.fee + charge)


def _require_group_postings(rows: list[VenueLedgerEntryRecord], ledger_ids: set[str]) -> None:
    """Keep the original settlement bound while separately replaying later margin charges."""
    settlement = [row for row in rows if row.ledger_type in {"trade", "margin"}]
    _require(
        bool(settlement) and ledger_ids <= {row.venue_ledger_id for row in rows},
        "unproven_trade_group",
    )
    later = [row for row in rows if row.venue_ledger_id not in ledger_ids]
    if not later:
        return
    _require(any(row.ledger_type == "margin" for row in settlement), "unproven_trade_group")
    settled_at = max(_number(row.ledger_time_text) for row in settlement)
    _require(
        all(
            row.ledger_type in {"rollover", "collateralconversion"}
            and _number(row.ledger_time_text) > settled_at
            for row in later
        ),
        "unproven_trade_group",
    )


def _group_references(replay: CashReplay) -> dict[str, str]:
    """Bind only distinct, complete groups to the native rows named by their proof."""
    if not replay.trade_groups:
        return {}
    local_refs = {fill.refid for fill in replay.fills}
    native_rows: dict[str, list[VenueLedgerEntryRecord]] = {}
    for posting in replay.postings:
        row = posting.entry
        native_rows.setdefault(row.refid, []).append(row)
    aggregate_refs: set[str] = set()
    refs: dict[str, str] = {}
    for group in replay.trade_groups:
        aggregate = group.aggregate_refid
        _identity(aggregate, *group.member_refids, *group.ledger_ids)
        members, ledger_ids = set(group.member_refids), set(group.ledger_ids)
        _require(
            aggregate not in local_refs and aggregate not in aggregate_refs,
            "ambiguous_trade_group",
        )
        _require(
            len(members) == len(group.member_refids) >= 2
            and members <= local_refs
            and members.isdisjoint(refs)
            and members.isdisjoint(native_rows),
            "unproven_trade_group",
        )
        _require(
            bool(ledger_ids) and len(ledger_ids) == len(group.ledger_ids),
            "unproven_trade_group",
        )
        _require_group_postings(native_rows.get(aggregate, []), ledger_ids)
        aggregate_refs.add(aggregate)
        refs.update(dict.fromkeys(members, aggregate))
    return refs


def _check_group_fill(first: CashFill, fill: CashFill) -> None:
    """Keep every group in the same pair, direction and execution mode."""
    _require(
        (first.base, first.quote, first.side, first.leverage)
        == (fill.base, fill.quote, fill.side, fill.leverage),
        "inconsistent_trade_group",
    )


def _add_leveraged_fill(
    trades: dict[str, LeveragedTrade],
    refid: str,
    fill: CashFill,
    amounts: tuple[Decimal, Decimal, Decimal],
) -> None:
    """Add raw economics to a single margin settlement event under the native refid."""
    size, cost, fee = amounts
    if (previous := trades.get(refid)) is not None:
        size += previous.size
        cost += previous.cost
        fee += previous.fee
    trades[refid] = LeveragedTrade(
        refid, fill.base.asset, fill.quote.asset, fill.side, size, cost, fee
    )


def _local_legs(
    anchor: CashCut, replay: CashReplay, rules: dict[CashAsset, CashHalfUpPolicy]
) -> tuple[_Legs, list[LeveragedTrade], dict[str, list[Decimal]]]:
    """Cover every local sequence exactly once with distinct venue trade identities.

    Trades with leverage come back on their own, because they have no legs.
    Certified groups change only the economic comparison reference.
    """
    seen: set[str] = set()
    legs: _Legs = {}
    trades: dict[str, LeveragedTrade] = {}
    group_refs = _group_references(replay)
    first_members: dict[str, CashFill] = {}
    group_fees: dict[str, list[Decimal]] = {}
    for sequence, fill in enumerate(replay.fills, start=anchor.source_watermark + 1):
        _require(fill.wallet_public_id == anchor.wallet_public_id, "foreign_fill")
        _require(
            type(fill.scope_sequence) is int and fill.scope_sequence == sequence, "execution_gap"
        )
        _require(fill.refid not in seen, "duplicate_execution")
        seen.add(fill.refid)
        amounts = _fill_amounts(fill, replay.interval.margin_free)
        refid = group_refs.get(fill.refid, fill.refid)
        if refid != fill.refid:
            _check_group_fill(first_members.setdefault(refid, fill), fill)
        if fill.leverage is None:
            _add_cash_fill(legs, fill, rules, amounts, refid)
        else:
            _add_leveraged_fill(trades, refid, fill, amounts)
            if refid != fill.refid:
                group_fees.setdefault(refid, []).append(amounts[2])
    _require(all(leg.amount != 0 for leg in legs.values()), "zero_posted_amount")
    return legs, list(trades.values()), group_fees


def _require_margin_group_rounding(
    group_fees: dict[str, list[Decimal]],
    postings: list[CashPosting],
    rules: dict[CashAsset, CashHalfUpPolicy],
) -> None:
    """Refuse a margin group when the two observed fee rounding methods disagree."""
    if not group_fees:
        return
    for posting in postings:
        row = posting.entry
        fees = group_fees.get(row.refid)
        if row.ledger_type != "margin" or fees is None:
            continue
        asset = CashAsset(posting.stream, row.aclass, row.asset)
        _require(asset in rules, "missing_posting_rule")
        scale = rules[asset].fee_decimals
        total = sum(fees, Decimal(0))
        per_fill = sum(_posted(fee, scale) for fee in fees)
        _require(per_fill == _posted(total, scale), "rounding_unproven")


def _native_key(
    posting: CashPosting,
    wallet: str,
    margin_free: bool,
    *,
    allow_leveraged_posting: bool = False,
) -> CashAsset:
    """Reject foreign postings and movements that are neither a supported trade nor a reward."""
    row = posting.entry
    _identity(row.venue_ledger_id, row.refid, posting.stream, row.aclass, row.asset)
    _require(
        row.wallet_public_id == wallet and row.exchange == "kraken" and row.mode == "live",
        "foreign_posting",
    )
    _require(
        (row.ledger_type == "trade" and row.subtype == "tradespot")
        or row.is_staking_reward
        or allow_leveraged_posting
        or (margin_free is not True and row.ledger_type in LEVERAGE_TYPES),
        "unsupported_posting",
    )
    return CashAsset(posting.stream, row.aclass, row.asset)


def _posting_stamp(row: VenueLedgerEntryRecord, rollover_refs: frozenset[str]) -> Decimal:
    """Read a nonnegative posting timestamp, classifying rollover rows safely."""
    is_rollover_related = row.ledger_type == "rollover" or (
        row.ledger_type == "collateralconversion" and row.refid in rollover_refs
    )
    reason = "margin_rollover_unproven" if is_rollover_related else "invalid_decimal"
    return _nonnegative_time(row.ledger_time_text, reason)


def _apply_posting(
    row: VenueLedgerEntryRecord,
    asset: CashAsset,
    ledger: _Balances,
    *,
    defer_negative_fee: bool = False,
    malformed_reason: str = "invalid_decimal",
) -> _Leg:
    """Verify running venue balances before comparing against local fills."""
    _require(asset in ledger, "unknown_balance_stream")
    leg = _Leg(
        _number_with_reason(row.amount_text, malformed_reason),
        _number_with_reason(row.fee_text, malformed_reason),
    )
    if not defer_negative_fee:
        _require(leg.fee >= 0, "unsupported_fee")
    after = ledger[asset] + leg.amount - leg.fee
    _require(after == _number(row.balance_text), "native_balance_chain_break")
    _require(after >= 0, "negative_balance")
    ledger[asset] = after
    return leg


def _native_legs(
    replay: CashReplay,
    anchor: CashCut,
    ledger: _Balances,
    leveraged_refs: frozenset[str],
    local_keys: frozenset[tuple[str, CashAsset]],
) -> tuple[_Legs, list[CashPosting]]:
    """Replay the certified ordered manifest without sorting or silently deduplicating.

    Several postings can share a time. Their running balances then prove the order.
    """
    ids = tuple(p.entry.venue_ledger_id for p in replay.postings)
    _require(
        ids == replay.interval.venue_ledger_ids and len(set(ids)) == len(ids), "invalid_manifest"
    )
    start, end = _number(anchor.time_text), _number(replay.current.time_text)
    last = start
    trade_times: dict[str, Decimal] = {}
    legs: _Legs = {}
    leveraged: list[CashPosting] = []
    rollover_refs = frozenset(
        posting.entry.refid
        for posting in replay.postings
        if posting.entry.ledger_type == "rollover"
    )
    margin_moments = frozenset(
        (posting.entry.refid, parsed)
        for posting in replay.postings
        if posting.entry.ledger_type == "margin"
        and (parsed := _try_nonnegative_time(posting.entry.ledger_time_text)) is not None
    )
    has_rollover = bool(rollover_refs)
    for posting in replay.postings:
        row = posting.entry
        leveraged_non_margin = (
            has_rollover
            and replay.interval.margin_free is not True
            and row.ledger_type not in LEVERAGE_TYPES
            and row.refid in leveraged_refs
        )
        asset = _native_key(
            posting,
            anchor.wallet_public_id,
            replay.interval.margin_free,
            allow_leveraged_posting=leveraged_non_margin,
        )
        stamp = (
            _posting_stamp(row, rollover_refs) if has_rollover else _number(row.ledger_time_text)
        )
        _require(start < stamp <= end and last <= stamp, "native_ordering_unproven")
        last = stamp
        if row.is_staking_reward:
            _apply_posting(row, asset, ledger)
            continue
        if row.ledger_type in LEVERAGE_TYPES or leveraged_non_margin:
            is_rollover_evidence = row.ledger_type == "rollover" or (
                row.ledger_type == "collateralconversion"
                and row.refid in rollover_refs
                and (row.refid, stamp) not in margin_moments
            )
            malformed = "margin_rollover_unproven" if is_rollover_evidence else "invalid_decimal"
            _apply_posting(
                row,
                asset,
                ledger,
                defer_negative_fee=has_rollover,
                malformed_reason=malformed,
            )
            leveraged.append(posting)
            continue
        key = row.refid, asset
        if has_rollover and replay.interval.margin_free is not True and key not in local_keys:
            _apply_posting(row, asset, ledger, defer_negative_fee=True)
            leveraged.append(posting)
            continue
        _require(key not in legs, "ambiguous_trade_legs")
        _require(trade_times.setdefault(row.refid, stamp) == stamp, "split_trade_time")
        leg = _apply_posting(
            row,
            asset,
            ledger,
            defer_negative_fee=has_rollover and replay.interval.margin_free is not True,
        )
        legs[key] = leg
        if leg.fee < 0:
            leveraged.append(posting)
    return legs, leveraged


def _credit_rewards(expected: _Balances, replay: CashReplay) -> None:
    """Add staking rewards as credits of their own, because no local fill explains them.

    They never become legs, so they cannot stand in for a missing or wrong fill. An entry
    that carries the reference of a local fill is no reward and refuses the comparison.
    ``_native_legs`` has checked the running balance of each one before.
    """
    fills = {fill.refid for fill in replay.fills} | {
        group.aggregate_refid for group in replay.trade_groups
    }
    for posting in replay.postings:
        row = posting.entry
        if row.is_staking_reward:
            _require(row.refid not in fills, "unsupported_posting")
            asset = CashAsset(posting.stream, row.aclass, row.asset)
            expected[asset] += _number(row.amount_text) - _number(row.fee_text)


def _leverage_movements(
    expected: _Balances,
    rules: dict[CashAsset, CashHalfUpPolicy],
    trades: list[LeveragedTrade],
    postings: list[CashPosting],
    replay: CashReplay,
) -> bool:
    """Add what the trades with leverage moved, and tell whether their rows agree."""
    if not trades and not postings:
        return True
    assets = _assets_by_code(expected, rules, replay.fills)
    result = evaluate_round_trips(
        RoundTripRequest(
            trades=trades,
            postings=[posting.entry for posting in postings],
            decimals=_decimals(rules),
            native_trade_times={
                group.aggregate_refid: group.trade_time
                for group in replay.trade_groups
                if group.trade_time is not None
            },
        )
    )
    if result.reason is not None:
        raise _IncompleteError(result.reason)
    for code, amount in result.movements.items():
        expected[assets[code]] += amount
    return result.agrees


def _assets_by_code(
    expected: _Balances, rules: dict[CashAsset, CashHalfUpPolicy], fills: tuple[CashFill, ...]
) -> dict[str, CashAsset]:
    """Find the one stream of each raw code, because a round trip knows only codes."""
    used = {asset for fill in fills for asset in (fill.base, fill.quote, fill.fee_asset)}
    assets: dict[str, CashAsset] = {}
    for asset in expected.keys() | rules.keys() | used:
        _require(assets.setdefault(asset.asset, asset) == asset, "ambiguous_asset_name")
    return assets


def _decimals(rules: dict[CashAsset, CashHalfUpPolicy]) -> dict[str, int]:
    """Take the scale of each raw code, which has to be the same for amount and fee."""
    for rule in rules.values():
        _require(rule.amount_decimals == rule.fee_decimals, "invalid_posting_precision")
    return {asset.asset: rule.amount_decimals for asset, rule in rules.items()}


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
    count = replay.current.source_watermark - anchor.source_watermark
    _require(count == len(replay.fills), "missing_executions")
    rules = _posting_rules(replay.interval)
    local, trades, group_fees = _local_legs(anchor, replay, rules)
    native, leveraged = _native_legs(
        replay,
        anchor,
        ledger,
        frozenset(trade.refid for trade in trades),
        frozenset(local.keys()),
    )
    _require(local.keys() == native.keys(), "unattributed_trade_legs")
    _require_margin_group_rounding(group_fees, leveraged, rules)
    for (_, asset), leg in local.items():
        expected[asset] += leg.amount - leg.fee
    _credit_rewards(expected, replay)
    leverage_agrees = _leverage_movements(expected, rules, trades, leveraged, replay)
    comparisons = tuple(CashComparison(k, expected[k], ledger[k], actual[k]) for k in expected)
    if local != native or not leverage_agrees:
        return CashResult("mismatched", "execution_ledger_mismatch", comparisons)
    if expected != actual:
        return CashResult("mismatched", "closing_balance_mismatch", comparisons)
    return CashResult("matched", None, comparisons)


def evaluate_cash_replay(replay: CashReplay) -> CashResult:
    """Check a certified interval of a margin-enabled Kraken Spot account.

    Args:
        replay: Complete ordered evidence for the interval after the opening cut
            up to and including the current cut. Explicit zero totals are required
            for inactive assets. Both cuts must cover the same inventory.
            Each amount has at most 64 digits. The 160-digit local context covers
            the full integer and fractional ranges plus carries across the batch.

    Returns:
        An exact comparison or a refusal. Trades without leverage are supported
        (trade/tradespot), staking rewards, and trades with leverage that were opened
        and closed in the interval, if their leverage is proven. A flat closing
        snapshot cannot clear any other margin event.
    """
    try:
        with localcontext(Context(prec=160, traps=[Inexact])):
            return _compare(replay)
    except _IncompleteError as exc:
        return CashResult("incomplete", str(exc))
