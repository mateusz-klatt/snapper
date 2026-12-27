"""Compare Kraken Spot margin lots, native charges, settlements and cash between cuts.

This module implements the pure, offline Stage 2 comparison for ``margin_ledger_replay``
without database, network or write authority. It keeps three quantities separate:

1. Posted cash per proven balance stream and raw venue asset (``ZEUR``, ``EURC``,
   ``XXBT``, ``XXRP``, ``SOL.F``), updated strictly by ``amount - fee`` from
   certified native ledger rows bound to captured window versions and provider counts.
2. Owned margin lots keyed by opening trade ``refid``, verified by two-way match
   between local fills (including quantized margin fees) and native trade details,
   applied in proven chronological event order, and compared both per lot against
   ``current.lots`` and by gross remaining long/short exposure per market.
3. Affirmative partial-close basis and liability-extinction proofs across trades,
   settlements and forced venue closures on both cuts, keeping missing proofs
   ``incomplete`` and revoking prior authority whenever conflicting versions appear.
"""

import re
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP
from decimal import Context
from decimal import Decimal
from decimal import Inexact
from decimal import localcontext
from typing import Literal

from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashComparison
from snapper.application.portfolio.margin_cash_replay import CashFill
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashPosting
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

type MarginLotSide = Literal["long", "short"]
type MarginTradeSide = Literal["buy", "sell"]
type MarginVerdictStatus = Literal["matched", "mismatched", "incomplete"]
type NonPostingKind = Literal["quoted_fee", "opening_aggregate", "modeled_accrual"]
type _EntrySignature = tuple[tuple[str, ...], str]


@dataclass(frozen=True)
class MarginLotSnapshot:
    """Certified open margin lot at an opening or closing cut.

    ``basis_certified`` defaults to ``False`` and must be affirmatively ``True``.
    """

    opening_refid: str
    market: str
    side: MarginLotSide
    leverage: int
    original_size_text: str
    remaining_size_text: str
    basis_certified: bool = False
    liability_asset: str = ""
    liability_extinguished: bool = False


@dataclass(frozen=True)
class MarginGrossPosition:
    """Independently observed venue gross long and short exposure for one market."""

    market: str
    long_size_text: str
    short_size_text: str


@dataclass(frozen=True)
class MarginUnmatchedVenueClosure:
    """Venue-reported position closure requiring witnessed lifecycle association."""

    opening_refid: str
    kind: Literal["forced_liquidation", "unattributed_venue_close"]
    remaining_size_text: str
    proven_lifecycle_association: bool = False


@dataclass(frozen=True)
class MarginCut:
    """Certified opening or closing account state for a margin-enabled Spot wallet."""

    wallet_public_id: str
    account_scope: str
    certificate_id: str
    time_text: str
    source_watermark: int
    balances: tuple[CashBalance, ...]
    gross_positions: tuple[MarginGrossPosition, ...]
    certified: bool
    lots: tuple[MarginLotSnapshot, ...] = ()
    unmatched_venue_closures: tuple[MarginUnmatchedVenueClosure, ...] = ()


@dataclass(frozen=True)
class MarginTradeFill:
    """Local leveraged Spot execution with fee, stored lot allocation and proof flags."""

    wallet_public_id: str
    scope_sequence: int
    refid: str
    market: str
    side: MarginTradeSide
    leverage: int
    size_text: str
    fee_text: str
    fee_asset: CashAsset
    closing: bool
    opening_refid: str | None = None
    partial_basis_certified: bool = False
    liability_extinguished: bool = False


@dataclass(frozen=True)
class NativeMarginTrade:
    """Independently captured native Kraken trade details for one leveraged fill."""

    refid: str
    market: str
    side: MarginTradeSide
    leverage: int
    size_text: str
    closing: bool
    opening_refid: str | None = None


@dataclass(frozen=True)
class MarginSettlementLink:
    """Explicit link between a ``settled`` posting group, its lot and liability end."""

    settlement_refid: str
    opening_refid: str
    settled_size_text: str
    liability_extinguished: bool
    partial_basis_certified: bool = False


@dataclass(frozen=True)
class MarginNonPostingObservation:
    """Informational fee quote, mutable opening aggregate or internal accrual estimate.

    These observations are retained for audit and must never debit or credit cash.
    """

    observation_id: str
    kind: NonPostingKind
    asset: str
    amount_text: str


@dataclass(frozen=True)
class MarginRange:
    """Certified manifest and optional resumed-page capture passes between two cuts."""

    anchor_certificate_id: str
    current_certificate_id: str
    venue_ledger_ids: tuple[str, ...]
    certified: bool
    posting_rules: tuple[CashHalfUpPolicy, ...] = ()
    reported_count: int | None = None
    capture_passes: tuple[tuple[VenueLedgerEntryRecord, ...], ...] = ()


@dataclass(frozen=True)
class MarginReplay:
    """Complete evidence bundle for one offline Stage 2 margin replay comparison."""

    anchor: MarginCut | None
    current: MarginCut
    interval: MarginRange
    postings: tuple[CashPosting, ...]
    cash_fills: tuple[CashFill, ...] = ()
    margin_fills: tuple[MarginTradeFill, ...] = ()
    native_margin_trades: tuple[NativeMarginTrade, ...] = ()
    settlements: tuple[MarginSettlementLink, ...] = ()
    non_posting_observations: tuple[MarginNonPostingObservation, ...] = ()


@dataclass(frozen=True)
class MarginPositionComparison:
    """Gross remaining long and short comparison for one market, never netted."""

    market: str
    expected_long: Decimal
    actual_long: Decimal
    expected_short: Decimal
    actual_short: Decimal


@dataclass(frozen=True)
class WindowValidationResult:
    """Outcome of checking resumed ledger page captures for count and content integrity."""

    valid: bool
    reason: str | None
    unique_ids: tuple[str, ...]
    conflicting_ids: tuple[str, ...]
    withdraw_prior_authority: bool


@dataclass(frozen=True)
class MarginResult:
    """Offline Stage 2 verdict with cash and gross-position comparisons."""

    status: MarginVerdictStatus
    reason: str | None
    cash_comparisons: tuple[CashComparison, ...] = ()
    position_comparisons: tuple[MarginPositionComparison, ...] = ()
    native_charge_deltas: tuple[tuple[str, Decimal], ...] = ()
    withdraw_prior_authority: bool = False


@dataclass
class _WorkingLot:
    """Mutable replay state for one identified opening margin lot."""

    opening_refid: str
    market: str
    side: MarginLotSide
    leverage: int
    original_size: Decimal
    remaining_size: Decimal
    basis_certified: bool
    opened_at: Decimal
    last_event_at: Decimal
    reduced_in_window: bool
    closed_in_window: bool
    liability_extinguished: bool


@dataclass(frozen=True)
class _CashLeg:
    """Signed gross movement and fee in one balance stream."""

    amount: Decimal
    fee: Decimal


@dataclass(frozen=True)
class _MarginStepSpec:
    """Validated margin execution economics for either local or native lot replay."""

    refid: str
    market: str
    side: MarginTradeSide
    leverage: int
    size: Decimal
    closing: bool
    opening_refid: str | None
    partial_basis_certified: bool
    liability_extinguished: bool


@dataclass(frozen=True)
class _PreparedExecutions:
    """Validated local cash legs, margin fee expectations and local/native step specs."""

    cash_legs: dict[tuple[str, CashAsset], _CashLeg]
    margin_fees: dict[tuple[str, CashAsset], Decimal]
    margin_order: tuple[str, ...]
    local_specs: dict[str, _MarginStepSpec]
    native_specs: dict[str, _MarginStepSpec]
    margin_exec_mismatch: bool


@dataclass
class _LifecycleTracker:
    """Chronological lot and execution state threaded through native posting replay."""

    local_lots: dict[str, _WorkingLot]
    native_lots: dict[str, _WorkingLot]
    executions: _PreparedExecutions
    settlements: dict[str, MarginSettlementLink]
    applied_margin_order: list[str]
    margin_times: dict[str, Decimal]
    settled_times: dict[str, Decimal]


@dataclass(frozen=True)
class _NativePostingOutcome:
    """Collected cash legs, margin fees and net charge deltas from native postings."""

    tradespot: dict[tuple[str, CashAsset], _CashLeg]
    margin_fees: dict[tuple[str, CashAsset], Decimal]
    charge_deltas: dict[str, Decimal]


type _Balances = dict[CashAsset, Decimal]
type _CashLegs = dict[tuple[str, CashAsset], _CashLeg]


class _IncompleteMarginError(Exception):
    """Raised internally when evidence cannot support a certified comparison."""

    def __init__(self, reason: str, *, withdraw_authority: bool = False) -> None:
        """Record the deterministic refusal reason and authority-revocation flag."""
        super().__init__(reason)
        self.cause_code = reason
        self.withdraw_authority = withdraw_authority


def _require(proven: bool, reason: str, *, withdraw_authority: bool = False) -> None:
    """Fail closed with ``reason`` whenever ``proven`` is false."""
    if not proven:
        raise _IncompleteMarginError(reason, withdraw_authority=withdraw_authority)


def _identity(*parts: str) -> None:
    """Require non-empty trimmed string identifiers without normalizing venue codes."""
    for part in parts:
        _require(isinstance(part, str) and bool(part) and part == part.strip(), "invalid_identity")


def _number(text: str) -> Decimal:
    """Parse a bounded plain decimal lexeme without float or scientific notation."""
    _require(
        isinstance(text, str)
        and len(text) <= 64
        and re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", text) is not None,
        "invalid_decimal",
    )
    return Decimal(text)


def _entry_signature(row: VenueLedgerEntryRecord) -> _EntrySignature:
    """Return the immutable economic, scope and running-balance signature of an entry."""
    content = (
        row.wallet_public_id,
        row.exchange,
        row.mode,
        row.refid,
        row.ledger_time_text,
        row.ledger_type,
        row.subtype,
        row.aclass,
        row.asset,
        row.amount_text,
        row.fee_text,
    )
    return content, row.balance_text


def _collect_pass_signatures(
    passes: Sequence[Sequence[VenueLedgerEntryRecord]],
) -> tuple[dict[str, _EntrySignature], tuple[str, ...], tuple[str, ...]]:
    """Index unique captured entry signatures and identify any conflicting duplicate IDs."""
    seen: dict[str, _EntrySignature] = {}
    ordered_ids: list[str] = []
    conflicts: list[str] = []
    for page in passes:
        for row in page:
            vid = row.venue_ledger_id
            sig = _entry_signature(row)
            if vid not in seen:
                seen[vid] = sig
                ordered_ids.append(vid)
            elif seen[vid] != sig and vid not in conflicts:
                conflicts.append(vid)
    return seen, tuple(ordered_ids), tuple(conflicts)


def verify_ledger_window_passes(
    reported_count: int | None,
    passes: Sequence[Sequence[VenueLedgerEntryRecord]],
) -> WindowValidationResult:
    """Validate resumed ledger page captures for duplicate overlap, conflicts and count.

    Same-ID, same-content repeats across resumed pages are idempotent and count
    once. Any changed economic field, scope or balance on a repeated ID marks a
    source version conflict and requires withdrawing prior certificate authority.
    When ``passes`` is non-empty, an integer ``reported_count`` is required.

    Args:
        reported_count: Provider total for the frozen window.
        passes: Ordered page captures from one or more resumed collection passes.

    Returns:
        Unique IDs, conflicting IDs, authority-withdrawal flag and validity.
    """
    _, unique_ids, conflicts = _collect_pass_signatures(passes)
    if conflicts:
        return WindowValidationResult(
            valid=False,
            reason="source_version_conflict",
            unique_ids=unique_ids,
            conflicting_ids=conflicts,
            withdraw_prior_authority=True,
        )
    count_missing = bool(passes) and reported_count is None
    count_bad = reported_count is not None and (
        type(reported_count) is not int or reported_count < 0 or len(unique_ids) != reported_count
    )
    if count_missing or count_bad:
        return WindowValidationResult(
            valid=False,
            reason="native_count_unexplained",
            unique_ids=unique_ids,
            conflicting_ids=(),
            withdraw_prior_authority=False,
        )
    return WindowValidationResult(
        valid=True,
        reason=None,
        unique_ids=unique_ids,
        conflicting_ids=(),
        withdraw_prior_authority=False,
    )


def _check_window_capture(interval: MarginRange, postings: tuple[CashPosting, ...]) -> None:
    """Enforce conflict revocation first, bind captured versions and require provider count."""
    if interval.capture_passes:
        seen, unique_ids, conflicts = _collect_pass_signatures(interval.capture_passes)
        _require(not conflicts, "source_version_conflict", withdraw_authority=True)
        for posting in postings:
            vid = posting.entry.venue_ledger_id
            if vid in seen:
                _require(
                    _entry_signature(posting.entry) == seen[vid],
                    "source_version_conflict",
                    withdraw_authority=True,
                )
        _require(
            type(interval.reported_count) is int and interval.reported_count == len(unique_ids),
            "native_count_unexplained",
        )
        _require(
            len(interval.venue_ledger_ids) == len(unique_ids)
            and set(interval.venue_ledger_ids) == set(unique_ids),
            "invalid_manifest",
        )
        return
    if interval.reported_count is not None:
        _require(
            type(interval.reported_count) is int
            and interval.reported_count == len(interval.venue_ledger_ids),
            "native_count_unexplained",
        )


def _validate_non_posting_observations(
    observations: tuple[MarginNonPostingObservation, ...],
) -> None:
    """Validate non-posting observations while guaranteeing zero cash effect."""
    seen_ids: set[str] = set()
    for item in observations:
        _identity(item.observation_id, item.asset)
        _require(
            item.kind in ("quoted_fee", "opening_aggregate", "modeled_accrual"),
            "invalid_observation",
        )
        _require(item.observation_id not in seen_ids, "duplicate_observation")
        _number(item.amount_text)
        seen_ids.add(item.observation_id)


def _balances_from_cut(cut: MarginCut) -> _Balances:
    """Extract and validate nonnegative stream balances from a certified cut."""
    _identity(cut.wallet_public_id, cut.account_scope, cut.certificate_id)
    _require(cut.certified is True, "uncertified_cut")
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


def _gross_from_cut(cut: MarginCut) -> dict[str, tuple[Decimal, Decimal]]:
    """Extract per-market gross long and short quantities from a certified cut."""
    observed: dict[str, tuple[Decimal, Decimal]] = {}
    for item in cut.gross_positions:
        _identity(item.market)
        _require(item.market not in observed, "duplicate_market_position")
        long_qty = _number(item.long_size_text)
        short_qty = _number(item.short_size_text)
        _require(long_qty >= 0 and short_qty >= 0, "negative_position")
        observed[item.market] = (long_qty, short_qty)
    return observed


def _clone_lots(lots: dict[str, _WorkingLot]) -> dict[str, _WorkingLot]:
    """Duplicate seeded opening lots for independent local vs native replay."""
    return {
        key: _WorkingLot(
            opening_refid=lot.opening_refid,
            market=lot.market,
            side=lot.side,
            leverage=lot.leverage,
            original_size=lot.original_size,
            remaining_size=lot.remaining_size,
            basis_certified=lot.basis_certified,
            opened_at=lot.opened_at,
            last_event_at=lot.last_event_at,
            reduced_in_window=lot.reduced_in_window,
            closed_in_window=lot.closed_in_window,
            liability_extinguished=lot.liability_extinguished,
        )
        for key, lot in lots.items()
    }


def _validate_cut_lots(cut: MarginCut, mismatch_reason: str) -> dict[str, _WorkingLot]:
    """Load and validate a cut's open lots against its gross positions."""
    cut_time = _number(cut.time_text)
    lots: dict[str, _WorkingLot] = {}
    by_market: dict[str, list[Decimal]] = {}
    for lot in cut.lots:
        _identity(lot.opening_refid, lot.market)
        _require(lot.side in ("long", "short"), "invalid_side")
        _require(type(lot.leverage) is int and lot.leverage >= 2, "invalid_margin_leverage")
        _require(lot.opening_refid not in lots, "duplicate_opening_lot")
        original = _number(lot.original_size_text)
        remaining = _number(lot.remaining_size_text)
        _require(original > 0 and 0 < remaining <= original, "invalid_lot_quantity")
        _require(lot.basis_certified is True, "margin_partial_close_basis_unproven")
        lots[lot.opening_refid] = _WorkingLot(
            opening_refid=lot.opening_refid,
            market=lot.market,
            side=lot.side,
            leverage=lot.leverage,
            original_size=original,
            remaining_size=remaining,
            basis_certified=True,
            opened_at=cut_time,
            last_event_at=cut_time,
            reduced_in_window=False,
            closed_in_window=False,
            liability_extinguished=lot.liability_extinguished,
        )
        pair = by_market.setdefault(lot.market, [Decimal(0), Decimal(0)])
        pair[0 if lot.side == "long" else 1] += remaining
    cut_gross = _gross_from_cut(cut)
    for market, (exp_long, exp_short) in by_market.items():
        _require(cut_gross.get(market) == (exp_long, exp_short), mismatch_reason)
    for market, (obs_long, obs_short) in cut_gross.items():
        if market not in by_market:
            _require(obs_long == 0 and obs_short == 0, mismatch_reason)
    return lots


def _check_cuts(anchor: MarginCut, current: MarginCut, interval: MarginRange) -> None:
    """Validate cut ordering, scope identity, range certification and clean opening cut."""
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
    _require(0 <= _number(anchor.time_text) < _number(current.time_text), "invalid_cut_order")
    _require(not anchor.unmatched_venue_closures, "forced_liquidation_unlinked")


def _verify_venue_closures(
    lots: dict[str, _WorkingLot],
    closures: tuple[MarginUnmatchedVenueClosure, ...],
) -> None:
    """Bind every venue-reported closure to a witnessed lot reduction and remaining size."""
    seen: set[str] = set()
    for closure in closures:
        _identity(closure.opening_refid)
        _require(closure.opening_refid not in seen, "duplicate_venue_closure")
        seen.add(closure.opening_refid)
        rem = _number(closure.remaining_size_text)
        _require(rem >= 0, "invalid_lot_quantity")
        _require(closure.proven_lifecycle_association is True, "forced_liquidation_unlinked")
        lot = lots.get(closure.opening_refid)
        if lot is None:
            raise _IncompleteMarginError("forced_liquidation_lot_unknown")
        _require(
            lot.reduced_in_window and lot.remaining_size == rem,
            "forced_liquidation_quantity_mismatch",
        )


def _posting_rules(interval: MarginRange) -> dict[CashAsset, CashHalfUpPolicy]:
    """Index certified half-up rounding policies for cash and margin fee postings."""
    rules: dict[CashAsset, CashHalfUpPolicy] = {}
    for rule in interval.posting_rules:
        _require(rule.asset not in rules, "duplicate_posting_rule")
        for scale in (rule.amount_decimals, rule.fee_decimals):
            _require(type(scale) is int and 0 <= scale <= 62, "invalid_posting_precision")
        rules[rule.asset] = rule
    return rules


def _round_half_up(value: Decimal, decimals: int) -> Decimal:
    """Quantize a local execution magnitude once using certified scale."""
    quantum = Decimal(1).scaleb(-decimals)
    return value.quantize(quantum, rounding=ROUND_HALF_UP, context=Context(prec=160))


def _record_cash_fill(
    legs: _CashLegs, fill: CashFill, rules: dict[CashAsset, CashHalfUpPolicy]
) -> None:
    """Derive expected ``trade/tradespot`` legs for one unlevered execution."""
    _identity(fill.refid)
    _require(fill.leverage is None, "margin_execution_in_cash_fills")
    _require(fill.side in ("buy", "sell"), "invalid_side")
    _require(fill.base.asset != fill.quote.asset, "invalid_pair")
    _require(fill.fee_asset in (fill.base, fill.quote), "unsupported_fee_asset")
    size = _number(fill.size_text)
    cost = _number(fill.counter_amount_text)
    fee = _number(fill.fee_text)
    _require(size > 0 and cost > 0 and fee >= 0, "invalid_fill")
    direction = 1 if fill.side == "buy" else -1
    for asset, gross, sign in ((fill.base, size, direction), (fill.quote, cost, -direction)):
        _require(asset in rules, "missing_posting_rule")
        rule = rules[asset]
        amount = _round_half_up(gross, rule.amount_decimals)
        _require(amount > 0, "zero_posted_amount")
        charge = _round_half_up(fee, rule.fee_decimals) if asset == fill.fee_asset else Decimal(0)
        legs[fill.refid, asset] = _CashLeg(sign * amount, charge)


def _record_margin_fee(
    margin_fees: dict[tuple[str, CashAsset], Decimal],
    fill: MarginTradeFill,
    rules: dict[CashAsset, CashHalfUpPolicy],
) -> None:
    """Validate and quantize a local margin fill's expected native posting fee."""
    _identity(fill.fee_asset.stream, fill.fee_asset.aclass, fill.fee_asset.asset)
    _require(fill.fee_asset.aclass == "currency", "unsupported_asset_class")
    fee = _number(fill.fee_text)
    _require(fee >= 0, "invalid_fill")
    _require(fill.fee_asset in rules, "missing_posting_rule")
    margin_fees[fill.refid, fill.fee_asset] = _round_half_up(
        fee, rules[fill.fee_asset].fee_decimals
    )


def _build_margin_spec(
    raw: MarginTradeFill | NativeMarginTrade,
    *,
    partial_basis: bool,
    extinguished: bool,
) -> _MarginStepSpec:
    """Validate basic margin trade shape and return normalized Decimal economics."""
    _identity(raw.refid, raw.market)
    _require(raw.side in ("buy", "sell"), "invalid_side")
    _require(type(raw.leverage) is int and raw.leverage >= 2, "invalid_margin_leverage")
    size = _number(raw.size_text)
    _require(size > 0, "invalid_fill")
    if not raw.closing:
        _require(raw.opening_refid is None, "unexpected_opening_link")
    else:
        if raw.opening_refid is None:
            raise _IncompleteMarginError("margin_close_link_missing")
        _identity(raw.opening_refid)
    return _MarginStepSpec(
        refid=raw.refid,
        market=raw.market,
        side=raw.side,
        leverage=raw.leverage,
        size=size,
        closing=raw.closing,
        opening_refid=raw.opening_refid,
        partial_basis_certified=partial_basis,
        liability_extinguished=extinguished,
    )


def _bind_native_margin_trades(
    native_trades: tuple[NativeMarginTrade, ...],
    local_specs: dict[str, _MarginStepSpec],
) -> tuple[dict[str, _MarginStepSpec], bool]:
    """Match every local margin fill to independent native Kraken trade details."""
    native_specs: dict[str, _MarginStepSpec] = {}
    for trade in native_trades:
        _require(trade.refid not in native_specs, "duplicate_native_margin_trade")
        paired = local_specs.get(trade.refid)
        native_specs[trade.refid] = _build_margin_spec(
            trade,
            partial_basis=paired.partial_basis_certified if paired is not None else False,
            extinguished=paired.liability_extinguished if paired is not None else False,
        )
    _require(set(native_specs.keys()) == set(local_specs.keys()), "unmatched_native_margin_trade")
    mismatch = any(native_specs[refid] != local_specs[refid] for refid in local_specs)
    return native_specs, mismatch


def _prepare_executions(
    anchor: MarginCut,
    replay: MarginReplay,
    reserved_refids: set[str],
) -> _PreparedExecutions:
    """Validate contiguous execution sequences, reserved IDs, fees and native trades."""
    total_fills = len(replay.cash_fills) + len(replay.margin_fills)
    _require(
        replay.current.source_watermark - anchor.source_watermark == total_fills,
        "missing_executions",
    )
    all_fills: tuple[CashFill | MarginTradeFill, ...] = (*replay.cash_fills, *replay.margin_fills)
    for item in all_fills:
        _require(type(item.scope_sequence) is int, "execution_gap")
    tagged = sorted(((item.scope_sequence, item) for item in all_fills), key=lambda pair: pair[0])
    rules = _posting_rules(replay.interval)
    seen_refids = set(reserved_refids)
    cash_legs: _CashLegs = {}
    margin_fees: dict[tuple[str, CashAsset], Decimal] = {}
    margin_order: list[str] = []
    local_specs: dict[str, _MarginStepSpec] = {}
    for expected_seq, (seq, fill) in enumerate(tagged, start=anchor.source_watermark + 1):
        _require(fill.wallet_public_id == anchor.wallet_public_id, "foreign_fill")
        _require(seq == expected_seq, "execution_gap")
        _require(fill.refid not in seen_refids, "duplicate_execution")
        seen_refids.add(fill.refid)
        if isinstance(fill, CashFill):
            _record_cash_fill(cash_legs, fill, rules)
        else:
            local_specs[fill.refid] = _build_margin_spec(
                fill,
                partial_basis=fill.partial_basis_certified is True,
                extinguished=fill.liability_extinguished is True,
            )
            _record_margin_fee(margin_fees, fill, rules)
            margin_order.append(fill.refid)
    native_specs, exec_mismatch = _bind_native_margin_trades(
        replay.native_margin_trades, local_specs
    )
    return _PreparedExecutions(
        cash_legs=cash_legs,
        margin_fees=margin_fees,
        margin_order=tuple(margin_order),
        local_specs=local_specs,
        native_specs=native_specs,
        margin_exec_mismatch=exec_mismatch,
    )


def _index_settlement_links(
    settlements: tuple[MarginSettlementLink, ...],
) -> dict[str, MarginSettlementLink]:
    """Validate explicit settlement links before chronological posting replay."""
    by_refid: dict[str, MarginSettlementLink] = {}
    for link in settlements:
        _identity(link.settlement_refid, link.opening_refid)
        _require(link.settlement_refid not in by_refid, "duplicate_settlement_link")
        qty = _number(link.settled_size_text)
        _require(qty >= 0, "invalid_settlement_quantity")
        _require(link.liability_extinguished is True, "settlement_liability_unproven")
        by_refid[link.settlement_refid] = link
    return by_refid


def _apply_margin_spec_at(
    lots: dict[str, _WorkingLot],
    spec: _MarginStepSpec,
    stamp: Decimal,
) -> None:
    """Apply one opening or closing margin trade to ``lots`` at ``stamp``."""
    if not spec.closing:
        _require(spec.refid not in lots, "duplicate_opening_lot")
        lot_side: MarginLotSide = "long" if spec.side == "buy" else "short"
        lots[spec.refid] = _WorkingLot(
            opening_refid=spec.refid,
            market=spec.market,
            side=lot_side,
            leverage=spec.leverage,
            original_size=spec.size,
            remaining_size=spec.size,
            basis_certified=True,
            opened_at=stamp,
            last_event_at=stamp,
            reduced_in_window=False,
            closed_in_window=False,
            liability_extinguished=False,
        )
        return
    if spec.opening_refid is None or spec.opening_refid not in lots:
        raise _IncompleteMarginError("margin_close_link_unknown")
    target = lots[spec.opening_refid]
    expected_close_side: MarginTradeSide = "sell" if target.side == "long" else "buy"
    _require(
        target.market == spec.market and spec.side == expected_close_side,
        "margin_close_side_mismatch",
    )
    _require(stamp > target.last_event_at, "lifecycle_order_unproven")
    _require(spec.size <= target.remaining_size, "margin_overclose")
    target.remaining_size -= spec.size
    target.last_event_at = stamp
    target.reduced_in_window = True
    if target.remaining_size > 0 and not spec.partial_basis_certified:
        target.basis_certified = False
    if target.remaining_size == 0:
        target.closed_in_window = True
        target.liability_extinguished = spec.liability_extinguished


def _apply_settlement_at(
    lots: dict[str, _WorkingLot],
    link: MarginSettlementLink,
    stamp: Decimal,
) -> None:
    """Apply an explicit settlement link to a lot at ``stamp``."""
    lot = lots.get(link.opening_refid)
    if lot is None:
        raise _IncompleteMarginError("settlement_lot_unknown")
    _require(stamp > lot.last_event_at, "lifecycle_order_unproven")
    qty = _number(link.settled_size_text)
    if qty == 0:
        _require(
            lot.closed_in_window and lot.remaining_size == 0,
            "settlement_liability_unproven",
        )
        lot.last_event_at = stamp
        lot.liability_extinguished = True
        return
    _require(qty <= lot.remaining_size, "margin_overclose")
    lot.remaining_size -= qty
    lot.last_event_at = stamp
    lot.reduced_in_window = True
    if lot.remaining_size > 0 and link.partial_basis_certified is not True:
        lot.basis_certified = False
    if lot.remaining_size == 0:
        lot.closed_in_window = True
        lot.liability_extinguished = True


def _check_rollover_at(lots: dict[str, _WorkingLot], refid: str, stamp: Decimal) -> None:
    """Verify that a rollover charges an already-opened, still-active lot."""
    lot = lots.get(refid)
    if lot is None:
        raise _IncompleteMarginError("rollover_lot_unattributed")
    _require(lot.remaining_size > 0 and not lot.closed_in_window, "rollover_after_lot_closed")
    _require(stamp > lot.opened_at, "lifecycle_order_unproven")


def _advance_lifecycle_for_posting(
    row: VenueLedgerEntryRecord,
    stamp: Decimal,
    tracker: _LifecycleTracker,
) -> str:
    """Classify a native posting and apply any lot lifecycle step in chronological order."""
    pair = (row.ledger_type, row.subtype)
    local_specs = tracker.executions.local_specs
    native_specs = tracker.executions.native_specs
    if pair == ("trade", "tradespot"):
        return "tradespot"
    if pair == ("margin", "") or (
        pair == ("collateralconversion", "") and row.refid in local_specs
    ):
        _require(row.refid in local_specs, "native_execution_unattributed")
        if row.refid not in tracker.margin_times:
            tracker.margin_times[row.refid] = stamp
            tracker.applied_margin_order.append(row.refid)
            _apply_margin_spec_at(tracker.local_lots, local_specs[row.refid], stamp)
            _apply_margin_spec_at(tracker.native_lots, native_specs[row.refid], stamp)
        else:
            _require(tracker.margin_times[row.refid] == stamp, "split_trade_time")
        return "margin" if pair == ("margin", "") else "collateralconversion"
    if pair == ("rollover", ""):
        _check_rollover_at(tracker.local_lots, row.refid, stamp)
        _check_rollover_at(tracker.native_lots, row.refid, stamp)
        return "rollover"
    if pair == ("settled", "") or (
        pair == ("collateralconversion", "") and row.refid in tracker.settlements
    ):
        _require(row.refid in tracker.settlements, "settlement_liability_unproven")
        link = tracker.settlements[row.refid]
        if row.refid not in tracker.settled_times:
            tracker.settled_times[row.refid] = stamp
            _apply_settlement_at(tracker.local_lots, link, stamp)
            _apply_settlement_at(tracker.native_lots, link, stamp)
        else:
            tracker.local_lots[link.opening_refid].last_event_at = stamp
            tracker.native_lots[link.opening_refid].last_event_at = stamp
        return "settled" if pair == ("settled", "") else "collateralconversion"
    if pair == ("collateralconversion", ""):
        raise _IncompleteMarginError("native_execution_unattributed")
    raise _IncompleteMarginError("unsupported_posting")


def _check_posting_header(
    posting: CashPosting,
    wallet_public_id: str,
    bounds: tuple[Decimal, Decimal, Decimal],
    last_by_asset: dict[CashAsset, tuple[Decimal, str]],
) -> tuple[CashAsset, Decimal]:
    """Validate posting ownership, stream identity and strict per-stream ordering."""
    row = posting.entry
    _identity(row.venue_ledger_id, row.refid, posting.stream, row.aclass, row.asset)
    _require(
        row.wallet_public_id == wallet_public_id
        and row.exchange == "kraken"
        and row.mode == "live",
        "foreign_posting",
    )
    start, last_time, end = bounds
    stamp = _number(row.ledger_time_text)
    asset = CashAsset(posting.stream, row.aclass, row.asset)
    prev_stamp, prev_refid = last_by_asset.get(asset, (start, ""))
    same_event_leg = stamp == prev_stamp and prev_refid == row.refid and prev_refid != ""
    _require(
        start < stamp <= end and last_time <= stamp and (stamp > prev_stamp or same_event_leg),
        "native_ordering_unproven",
    )
    last_by_asset[asset] = (stamp, row.refid)
    return asset, stamp


def _record_non_tradespot_cash(
    kind: str,
    row: VenueLedgerEntryRecord,
    asset: CashAsset,
    amounts: tuple[Decimal, Decimal, Decimal],
    acc: tuple[
        _Balances,
        dict[str, Decimal],
        dict[tuple[str, CashAsset], Decimal],
        dict[tuple[str, CashAsset], Decimal],
        dict[str, set[int]],
    ],
) -> None:
    """Apply non-tradespot posting movements to expected cash, fee maps and conversion signs."""
    amount, fee, delta = amounts
    expected_cash, charge_deltas, local_fees, native_fees, conversion_signs = acc
    if kind == "margin":
        native_fees[row.refid, asset] = fee
        expected_fee = local_fees.get((row.refid, asset), fee)
        expected_cash[asset] += amount - expected_fee
    else:
        expected_cash[asset] += delta
    if kind == "collateralconversion":
        _require(delta != 0, "invalid_collateral_conversion")
        conversion_signs.setdefault(row.refid, set()).add(1 if delta > 0 else -1)
    charge_deltas[row.asset] = charge_deltas.get(row.asset, Decimal(0)) + delta


def _replay_native_postings(
    replay: MarginReplay,
    anchor: MarginCut,
    ledger: _Balances,
    expected_cash: _Balances,
    tracker: _LifecycleTracker,
) -> _NativePostingOutcome:
    """Replay certified native postings once, checking chains, ordering and lifecycles."""
    ids = tuple(p.entry.venue_ledger_id for p in replay.postings)
    _require(
        ids == replay.interval.venue_ledger_ids and len(set(ids)) == len(ids),
        "invalid_manifest",
    )
    start, end = _number(anchor.time_text), _number(replay.current.time_text)
    last_time = start
    last_by_asset: dict[CashAsset, tuple[Decimal, str]] = {}
    tradespot_times: dict[str, Decimal] = {}
    seen_legs: set[tuple[str, CashAsset, str, str]] = set()
    native_tradespot: _CashLegs = {}
    native_margin_fees: dict[tuple[str, CashAsset], Decimal] = {}
    conversion_signs: dict[str, set[int]] = {}
    witnessed_margin: set[str] = set()
    witnessed_settled: set[str] = set()
    charge_deltas: dict[str, Decimal] = {}
    for posting in replay.postings:
        row = posting.entry
        asset, stamp = _check_posting_header(
            posting, anchor.wallet_public_id, (start, last_time, end), last_by_asset
        )
        last_time = stamp
        kind = _advance_lifecycle_for_posting(row, stamp, tracker)
        if kind != "rollover":
            leg_key = (row.refid, asset, row.ledger_type, row.subtype)
            _require(leg_key not in seen_legs, "ambiguous_trade_legs")
            seen_legs.add(leg_key)
        _require(asset in ledger, "unknown_balance_stream")
        amount, fee = _number(row.amount_text), _number(row.fee_text)
        _require(fee >= 0, "unsupported_fee")
        delta = amount - fee
        after = ledger[asset] + delta
        _require(after == _number(row.balance_text), "native_balance_chain_break")
        _require(after >= 0, "negative_balance")
        ledger[asset] = after
        if kind == "tradespot":
            _require(tradespot_times.setdefault(row.refid, stamp) == stamp, "split_trade_time")
            native_tradespot[row.refid, asset] = _CashLeg(amount, fee)
        else:
            _record_non_tradespot_cash(
                kind,
                row,
                asset,
                (amount, fee, delta),
                (
                    expected_cash,
                    charge_deltas,
                    tracker.executions.margin_fees,
                    native_margin_fees,
                    conversion_signs,
                ),
            )
            if kind == "margin":
                witnessed_margin.add(row.refid)
            elif kind == "settled":
                witnessed_settled.add(row.refid)
    _require(
        all(signs == {-1, 1} for signs in conversion_signs.values()),
        "invalid_collateral_conversion",
    )
    _require(
        witnessed_margin == set(tracker.executions.local_specs.keys()),
        "owned_execution_unwitnessed",
    )
    _require(
        tracker.executions.margin_fees.keys() == native_margin_fees.keys(),
        "unattributed_margin_fee",
    )
    _require(
        tuple(tracker.applied_margin_order) == tracker.executions.margin_order,
        "lifecycle_order_unproven",
    )
    _require(witnessed_settled == set(tracker.settlements.keys()), "settlement_posting_missing")
    return _NativePostingOutcome(native_tradespot, native_margin_fees, charge_deltas)


def _verify_lot_proofs(lots: dict[str, _WorkingLot]) -> dict[str, list[Decimal]]:
    """Enforce sticky partial-basis and liability-extinction proofs on every lot."""
    expected_by_market: dict[str, list[Decimal]] = {}
    for lot in lots.values():
        _require(lot.basis_certified is True, "margin_partial_close_basis_unproven")
        if lot.closed_in_window:
            _require(lot.liability_extinguished is True, "margin_liability_extinction_unproven")
        pair = expected_by_market.setdefault(lot.market, [Decimal(0), Decimal(0)])
        if lot.remaining_size > 0:
            pair[0 if lot.side == "long" else 1] += lot.remaining_size
    return expected_by_market


def _open_lot_map(
    lots: dict[str, _WorkingLot],
) -> dict[str, tuple[str, MarginLotSide, int, Decimal, Decimal]]:
    """Project remaining open lots by ``opening_refid`` for cut-to-cut continuity checks."""
    return {
        key: (lot.market, lot.side, lot.leverage, lot.original_size, lot.remaining_size)
        for key, lot in lots.items()
        if lot.remaining_size > 0
    }


def _finalize_lots_and_positions(
    local_lots: dict[str, _WorkingLot],
    native_lots: dict[str, _WorkingLot],
    current: MarginCut,
    current_lots: dict[str, _WorkingLot],
) -> tuple[tuple[MarginPositionComparison, ...], bool, bool]:
    """Verify basis, liability, forced-closure and per-lot closing continuity."""
    expected_by_market = _verify_lot_proofs(local_lots)
    _verify_lot_proofs(native_lots)
    _verify_venue_closures(local_lots, current.unmatched_venue_closures)
    actual_by_market = _gross_from_cut(current)
    all_markets = list(dict.fromkeys([*expected_by_market.keys(), *actual_by_market.keys()]))
    comparisons: list[MarginPositionComparison] = []
    gross_mismatch = False
    for market in all_markets:
        exp_long, exp_short = expected_by_market.get(market, [Decimal(0), Decimal(0)])
        act_long, act_short = actual_by_market.get(market, (Decimal(0), Decimal(0)))
        if (exp_long, exp_short) != (act_long, act_short):
            gross_mismatch = True
        comparisons.append(
            MarginPositionComparison(
                market=market,
                expected_long=exp_long,
                actual_long=act_long,
                expected_short=exp_short,
                actual_short=act_short,
            )
        )
    lot_mismatch = _open_lot_map(local_lots) != _open_lot_map(current_lots)
    return tuple(comparisons), gross_mismatch, lot_mismatch


def _compare_margin(replay: MarginReplay) -> MarginResult:
    """Run all Stage 2 independent checks and return ``matched`` or ``mismatched``."""
    _check_window_capture(replay.interval, replay.postings)
    anchor = replay.anchor
    if anchor is None:
        raise _IncompleteMarginError("missing_anchor")
    expected_cash = _balances_from_cut(anchor)
    actual_cash = _balances_from_cut(replay.current)
    _check_cuts(anchor, replay.current, replay.interval)
    _require(expected_cash.keys() == actual_cash.keys(), "inventory_coverage")
    _validate_non_posting_observations(replay.non_posting_observations)
    local_lots = _validate_cut_lots(anchor, "anchor_lot_gross_mismatch")
    current_lots = _validate_cut_lots(replay.current, "current_lot_gross_mismatch")
    native_lots = _clone_lots(local_lots)
    executions = _prepare_executions(anchor, replay, set(local_lots.keys()))
    settlements = _index_settlement_links(replay.settlements)
    tracker = _LifecycleTracker(
        local_lots=local_lots,
        native_lots=native_lots,
        executions=executions,
        settlements=settlements,
        applied_margin_order=[],
        margin_times={},
        settled_times={},
    )
    ledger_cash = expected_cash.copy()
    outcome = _replay_native_postings(replay, anchor, ledger_cash, expected_cash, tracker)
    _require(
        executions.cash_legs.keys() == outcome.tradespot.keys(),
        "unattributed_trade_legs",
    )
    for (_, asset), leg in executions.cash_legs.items():
        expected_cash[asset] += leg.amount - leg.fee
    pos_comparisons, gross_mismatch, lot_mismatch = _finalize_lots_and_positions(
        local_lots, native_lots, replay.current, current_lots
    )
    cash_comparisons = tuple(
        CashComparison(k, expected_cash[k], ledger_cash[k], actual_cash[k]) for k in expected_cash
    )
    charges = tuple(sorted(outcome.charge_deltas.items()))
    exec_diff = (
        executions.cash_legs != outcome.tradespot
        or executions.margin_fees != outcome.margin_fees
        or executions.margin_exec_mismatch
    )
    if exec_diff:
        return MarginResult(
            "mismatched", "execution_ledger_mismatch", cash_comparisons, pos_comparisons, charges
        )
    if gross_mismatch:
        return MarginResult(
            "mismatched", "gross_position_mismatch", cash_comparisons, pos_comparisons, charges
        )
    if lot_mismatch:
        return MarginResult(
            "mismatched", "lot_position_mismatch", cash_comparisons, pos_comparisons, charges
        )
    if expected_cash != actual_cash:
        return MarginResult(
            "mismatched", "closing_balance_mismatch", cash_comparisons, pos_comparisons, charges
        )
    return MarginResult("matched", None, cash_comparisons, pos_comparisons, charges)


def evaluate_margin_replay(replay: MarginReplay) -> MarginResult:
    """Evaluate a certified Stage 2 Kraken Spot margin interval offline.

    Args:
        replay: Complete ordered evidence covering opening and closing cuts,
            resumed-page manifest, native postings, unlevered and leveraged
            fills with expected fees, independent native margin trade details,
            explicit settlement links and non-posting observations.

    Returns:
        ``matched`` only when every proof and independent cash, fee, per-lot and
        gross-position comparison agrees; ``mismatched`` on a certified economic,
        lot or gross-position difference; ``incomplete`` whenever any required
        proof, link, basis or count is missing.
    """
    try:
        with localcontext(Context(prec=160, traps=[Inexact])):
            return _compare_margin(replay)
    except _IncompleteMarginError as exc:
        return MarginResult(
            "incomplete",
            exc.cause_code,
            withdraw_prior_authority=exc.withdraw_authority,
        )
