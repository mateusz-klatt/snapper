"""Compare Kraken Spot margin lots, native charges, settlements and cash between cuts.

This module implements the pure, offline Stage 2 comparison for ``margin_ledger_replay``
without database, network or write authority. It keeps three quantities separate:

1. Posted cash per proven balance stream and raw venue asset (``ZEUR``, ``EURC``,
   ``XXBT``, ``XXRP``, ``SOL.F``), updated strictly by ``amount - fee`` from
   certified native ledger rows.
2. Owned margin lots keyed by opening trade ``refid``, compared by gross remaining
   long and short quantities per market without FIFO guessing or net cancellation.
3. Explicit liability and settlement links, keeping unlinked closes, unproven
   partial-close basis, forced venue liquidations, count deficits and conflicting
   resumed-page versions ``incomplete``.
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


@dataclass(frozen=True)
class MarginLotSnapshot:
    """Certified opening margin lot carried into the replay window."""

    opening_refid: str
    market: str
    side: MarginLotSide
    leverage: int
    original_size_text: str
    remaining_size_text: str
    basis_certified: bool = True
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
    """Venue-reported position closure without a proven owned closing execution."""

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
    """Local leveraged Spot execution bound to a native Kraken trade reference."""

    wallet_public_id: str
    scope_sequence: int
    refid: str
    market: str
    side: MarginTradeSide
    leverage: int
    size_text: str
    closing: bool
    opening_refid: str | None = None
    partial_basis_certified: bool = True
    liability_extinguished: bool = False


@dataclass(frozen=True)
class MarginSettlementLink:
    """Explicit link between a ``settled`` posting group, its lot and liability end."""

    settlement_refid: str
    opening_refid: str
    settled_size_text: str
    liability_extinguished: bool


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
    original_size: Decimal
    remaining_size: Decimal
    basis_certified: bool
    closed_in_window: bool
    liability_extinguished: bool


@dataclass(frozen=True)
class _CashLeg:
    """Signed gross movement and fee in one balance stream."""

    amount: Decimal
    fee: Decimal


type _Balances = dict[CashAsset, Decimal]
type _CashLegs = dict[tuple[str, CashAsset], _CashLeg]


class _IncompleteMarginError(Exception):
    """Raised internally when evidence cannot support a certified comparison."""

    def __init__(self, reason: str, *, withdraw_authority: bool = False) -> None:
        """Record the deterministic refusal reason and authority-revocation flag."""
        super().__init__(reason)
        self.reason = reason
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


def _entry_content_key(
    row: VenueLedgerEntryRecord,
) -> tuple[str, str, str, str, str, str, str, str, str, str, str]:
    """Return the immutable economic content tuple of a captured ledger entry."""
    return (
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


def verify_ledger_window_passes(
    reported_count: int | None,
    passes: Sequence[Sequence[VenueLedgerEntryRecord]],
) -> WindowValidationResult:
    """Validate resumed ledger page captures for duplicate overlap, conflicts and count.

    Same-ID, same-content repeats across resumed pages are idempotent and count
    once. Any changed economic field or balance on a repeated ID marks a source
    version conflict and requires withdrawing prior certificate authority.

    Args:
        reported_count: Provider total for the frozen window, when supplied.
        passes: Ordered page captures from one or more resumed collection passes.

    Returns:
        Unique IDs, conflicting IDs, authority-withdrawal flag and validity.
    """
    seen: dict[str, tuple[tuple[str, ...], str]] = {}
    ordered_ids: list[str] = []
    conflicts: list[str] = []
    for page in passes:
        for row in page:
            vid = row.venue_ledger_id
            signature = (_entry_content_key(row), row.balance_text)
            if vid not in seen:
                seen[vid] = signature
                ordered_ids.append(vid)
            elif seen[vid] != signature and vid not in conflicts:
                conflicts.append(vid)
    if conflicts:
        return WindowValidationResult(
            valid=False,
            reason="source_version_conflict",
            unique_ids=tuple(ordered_ids),
            conflicting_ids=tuple(conflicts),
            withdraw_prior_authority=True,
        )
    if reported_count is not None and (
        type(reported_count) is not int or reported_count < 0 or len(ordered_ids) != reported_count
    ):
        return WindowValidationResult(
            valid=False,
            reason="native_count_unexplained",
            unique_ids=tuple(ordered_ids),
            conflicting_ids=(),
            withdraw_prior_authority=False,
        )
    return WindowValidationResult(
        valid=True,
        reason=None,
        unique_ids=tuple(ordered_ids),
        conflicting_ids=(),
        withdraw_prior_authority=False,
    )


def _check_window_capture(interval: MarginRange) -> None:
    """Enforce resumed-page integrity and manifest matching when passes are supplied."""
    if not interval.capture_passes and interval.reported_count is None:
        return
    if interval.capture_passes:
        check = verify_ledger_window_passes(interval.reported_count, interval.capture_passes)
        if check.reason is not None:
            raise _IncompleteMarginError(
                check.reason,
                withdraw_authority=check.withdraw_prior_authority,
            )
        _require(check.unique_ids == interval.venue_ledger_ids, "invalid_manifest")
        return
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


def _seed_opening_lots(anchor: MarginCut) -> dict[str, _WorkingLot]:
    """Load and validate opening margin lots against the anchor's gross positions."""
    lots: dict[str, _WorkingLot] = {}
    by_market: dict[str, list[Decimal]] = {}
    for lot in anchor.lots:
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
            original_size=original,
            remaining_size=remaining,
            basis_certified=True,
            closed_in_window=False,
            liability_extinguished=lot.liability_extinguished,
        )
        pair = by_market.setdefault(lot.market, [Decimal(0), Decimal(0)])
        pair[0 if lot.side == "long" else 1] += remaining
    anchor_gross = _gross_from_cut(anchor)
    for market, (exp_long, exp_short) in by_market.items():
        _require(anchor_gross.get(market) == (exp_long, exp_short), "anchor_lot_gross_mismatch")
    for market, (obs_long, obs_short) in anchor_gross.items():
        if market not in by_market:
            _require(obs_long == 0 and obs_short == 0, "anchor_lot_gross_mismatch")
    return lots


def _check_cuts_and_closures(anchor: MarginCut, current: MarginCut, interval: MarginRange) -> None:
    """Validate cut ordering, scope identity and absence of unlinked venue liquidations."""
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
    for closure in current.unmatched_venue_closures:
        _identity(closure.opening_refid)
        _number(closure.remaining_size_text)
        _require(closure.proven_lifecycle_association is True, "forced_liquidation_unlinked")


def _posting_rules(interval: MarginRange) -> dict[CashAsset, CashHalfUpPolicy]:
    """Index certified half-up rounding policies for unlevered cash executions."""
    rules: dict[CashAsset, CashHalfUpPolicy] = {}
    for rule in interval.posting_rules:
        _require(rule.asset not in rules, "duplicate_posting_rule")
        for scale in (rule.amount_decimals, rule.fee_decimals):
            _require(type(scale) is int and 0 <= scale <= 62, "invalid_posting_precision")
        rules[rule.asset] = rule
    return rules


def _round_half_up(value: Decimal, decimals: int) -> Decimal:
    """Quantize a local cash execution magnitude once using certified scale."""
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


def _apply_margin_fill(lots: dict[str, _WorkingLot], fill: MarginTradeFill) -> None:
    """Open or reduce one identified margin lot without FIFO guessing or net erasure."""
    _identity(fill.refid, fill.market)
    _require(fill.side in ("buy", "sell"), "invalid_side")
    _require(type(fill.leverage) is int and fill.leverage >= 2, "invalid_margin_leverage")
    size = _number(fill.size_text)
    _require(size > 0, "invalid_fill")
    if not fill.closing:
        _require(fill.opening_refid is None, "unexpected_opening_link")
        _require(fill.refid not in lots, "duplicate_opening_lot")
        lot_side: MarginLotSide = "long" if fill.side == "buy" else "short"
        lots[fill.refid] = _WorkingLot(
            opening_refid=fill.refid,
            market=fill.market,
            side=lot_side,
            original_size=size,
            remaining_size=size,
            basis_certified=True,
            closed_in_window=False,
            liability_extinguished=False,
        )
        return
    if fill.opening_refid is None:
        raise _IncompleteMarginError("margin_close_link_missing")
    _identity(fill.opening_refid)
    target = lots.get(fill.opening_refid)
    if target is None:
        raise _IncompleteMarginError("margin_close_link_unknown")
    expected_close_side: MarginTradeSide = "sell" if target.side == "long" else "buy"
    _require(
        target.market == fill.market and fill.side == expected_close_side,
        "margin_close_side_mismatch",
    )
    _require(size <= target.remaining_size, "margin_overclose")
    target.remaining_size -= size
    if target.remaining_size > 0 and not fill.partial_basis_certified:
        target.basis_certified = False
    if target.remaining_size == 0:
        target.closed_in_window = True
        target.liability_extinguished = fill.liability_extinguished


def _replay_local_executions(
    anchor: MarginCut,
    replay: MarginReplay,
    lots: dict[str, _WorkingLot],
) -> tuple[_CashLegs, set[str]]:
    """Verify contiguous local execution sequences across cash and margin fills."""
    total_fills = len(replay.cash_fills) + len(replay.margin_fills)
    _require(
        replay.current.source_watermark - anchor.source_watermark == total_fills,
        "missing_executions",
    )
    tagged: list[tuple[int, CashFill | MarginTradeFill]] = [
        *((fill.scope_sequence, fill) for fill in replay.cash_fills),
        *((fill.scope_sequence, fill) for fill in replay.margin_fills),
    ]
    tagged.sort(key=lambda pair: pair[0])
    rules = _posting_rules(replay.interval)
    seen_refids: set[str] = set()
    cash_legs: _CashLegs = {}
    margin_refids: set[str] = set()
    for expected_seq, (seq, fill) in enumerate(tagged, start=anchor.source_watermark + 1):
        _require(fill.wallet_public_id == anchor.wallet_public_id, "foreign_fill")
        _require(type(seq) is int and seq == expected_seq, "execution_gap")
        _require(fill.refid not in seen_refids, "duplicate_execution")
        seen_refids.add(fill.refid)
        if isinstance(fill, CashFill):
            _record_cash_fill(cash_legs, fill, rules)
        else:
            _apply_margin_fill(lots, fill)
            margin_refids.add(fill.refid)
    return cash_legs, margin_refids


def _apply_settlement_links(
    settlements: tuple[MarginSettlementLink, ...],
    lots: dict[str, _WorkingLot],
) -> set[str]:
    """Apply explicit settlement links to lots and track proven settlement refids."""
    settled_refids: set[str] = set()
    for link in settlements:
        _identity(link.settlement_refid, link.opening_refid)
        _require(link.settlement_refid not in settled_refids, "duplicate_settlement_link")
        lot = lots.get(link.opening_refid)
        if lot is None:
            raise _IncompleteMarginError("settlement_lot_unknown")
        qty = _number(link.settled_size_text)
        _require(0 <= qty <= lot.remaining_size, "margin_overclose")
        _require(link.liability_extinguished is True, "settlement_liability_unproven")
        lot.remaining_size -= qty
        if lot.remaining_size == 0:
            lot.closed_in_window = True
            lot.liability_extinguished = True
        settled_refids.add(link.settlement_refid)
    return settled_refids


def _classify_posting(
    row: VenueLedgerEntryRecord,
    margin_refids: set[str],
    all_lot_ids: set[str],
    settled_refids: set[str],
) -> str:
    """Validate `(ledger_type, subtype)` and bind `refid` to owned lifecycle evidence."""
    pair = (row.ledger_type, row.subtype)
    if pair == ("trade", "tradespot"):
        return "tradespot"
    if pair == ("margin", ""):
        _require(row.refid in margin_refids, "native_execution_unattributed")
        return "margin"
    if pair == ("collateralconversion", ""):
        _require(
            row.refid in margin_refids or row.refid in settled_refids,
            "native_execution_unattributed",
        )
        return "collateralconversion"
    if pair == ("rollover", ""):
        _require(row.refid in all_lot_ids, "rollover_lot_unattributed")
        return "rollover"
    if pair == ("settled", ""):
        _require(row.refid in settled_refids, "settlement_liability_unproven")
        return "settled"
    raise _IncompleteMarginError("unsupported_posting")


def _replay_native_postings(
    replay: MarginReplay,
    anchor: MarginCut,
    ledger: _Balances,
    expected_cash: _Balances,
    refs: tuple[set[str], set[str], set[str]],
) -> tuple[_CashLegs, dict[str, Decimal]]:
    """Replay certified native postings once, checking chains and grouping movements."""
    margin_refids, all_lot_ids, settled_refids = refs
    ids = tuple(p.entry.venue_ledger_id for p in replay.postings)
    _require(
        ids == replay.interval.venue_ledger_ids and len(set(ids)) == len(ids),
        "invalid_manifest",
    )
    start, end = _number(anchor.time_text), _number(replay.current.time_text)
    last_time = start
    last_by_asset: dict[CashAsset, tuple[Decimal, str]] = {}
    native_tradespot: _CashLegs = {}
    witnessed_margin: set[str] = set()
    witnessed_settled: set[str] = set()
    charge_deltas: dict[str, Decimal] = {}
    for posting in replay.postings:
        row = posting.entry
        _identity(row.venue_ledger_id, row.refid, posting.stream, row.aclass, row.asset)
        _require(
            row.wallet_public_id == anchor.wallet_public_id
            and row.exchange == "kraken"
            and row.mode == "live",
            "foreign_posting",
        )
        stamp = _number(row.ledger_time_text)
        asset = CashAsset(posting.stream, row.aclass, row.asset)
        prev_stamp, prev_refid = last_by_asset.get(asset, (start, ""))
        same_event_leg = stamp == prev_stamp and prev_refid == row.refid and prev_refid != ""
        _require(
            start < stamp <= end and last_time <= stamp and (stamp > prev_stamp or same_event_leg),
            "native_ordering_unproven",
        )
        last_time = stamp
        last_by_asset[asset] = (stamp, row.refid)
        kind = _classify_posting(row, margin_refids, all_lot_ids, settled_refids)
        _require(asset in ledger, "unknown_balance_stream")
        amount, fee = _number(row.amount_text), _number(row.fee_text)
        _require(fee >= 0, "unsupported_fee")
        delta = amount - fee
        after = ledger[asset] + delta
        _require(after == _number(row.balance_text), "native_balance_chain_break")
        _require(after >= 0, "negative_balance")
        ledger[asset] = after
        if kind == "tradespot":
            key = (row.refid, asset)
            _require(key not in native_tradespot, "ambiguous_trade_legs")
            native_tradespot[key] = _CashLeg(amount, fee)
        else:
            expected_cash[asset] += delta
            charge_deltas[row.asset] = charge_deltas.get(row.asset, Decimal(0)) + delta
            if kind == "margin":
                witnessed_margin.add(row.refid)
            elif kind == "settled":
                witnessed_settled.add(row.refid)
    _require(witnessed_margin == margin_refids, "owned_execution_unwitnessed")
    _require(witnessed_settled == settled_refids, "settlement_posting_missing")
    return native_tradespot, charge_deltas


def _finalize_lots_and_positions(
    lots: dict[str, _WorkingLot],
    current: MarginCut,
) -> tuple[tuple[MarginPositionComparison, ...], bool]:
    """Verify basis and liability proofs on lots, then compare gross long/short by market."""
    expected_by_market: dict[str, list[Decimal]] = {}
    for lot in lots.values():
        _require(lot.basis_certified is True, "margin_partial_close_basis_unproven")
        if lot.closed_in_window:
            _require(lot.liability_extinguished is True, "margin_liability_extinction_unproven")
        pair = expected_by_market.setdefault(lot.market, [Decimal(0), Decimal(0)])
        if lot.remaining_size > 0:
            pair[0 if lot.side == "long" else 1] += lot.remaining_size
    actual_by_market = _gross_from_cut(current)
    all_markets = list(dict.fromkeys([*expected_by_market.keys(), *actual_by_market.keys()]))
    comparisons: list[MarginPositionComparison] = []
    mismatch = False
    for market in all_markets:
        exp_long, exp_short = expected_by_market.get(market, [Decimal(0), Decimal(0)])
        act_long, act_short = actual_by_market.get(market, (Decimal(0), Decimal(0)))
        if (exp_long, exp_short) != (act_long, act_short):
            mismatch = True
        comparisons.append(
            MarginPositionComparison(
                market=market,
                expected_long=exp_long,
                actual_long=act_long,
                expected_short=exp_short,
                actual_short=act_short,
            )
        )
    return tuple(comparisons), mismatch


def _compare_margin(replay: MarginReplay) -> MarginResult:
    """Run all Stage 2 independent checks and return ``matched`` or ``mismatched``."""
    anchor = replay.anchor
    if anchor is None:
        raise _IncompleteMarginError("missing_anchor")
    expected_cash = _balances_from_cut(anchor)
    actual_cash = _balances_from_cut(replay.current)
    _check_cuts_and_closures(anchor, replay.current, replay.interval)
    _require(expected_cash.keys() == actual_cash.keys(), "inventory_coverage")
    _check_window_capture(replay.interval)
    _validate_non_posting_observations(replay.non_posting_observations)
    lots = _seed_opening_lots(anchor)
    local_tradespot, margin_refids = _replay_local_executions(anchor, replay, lots)
    settled_refids = _apply_settlement_links(replay.settlements, lots)
    ledger_cash = expected_cash.copy()
    native_tradespot, charge_deltas = _replay_native_postings(
        replay,
        anchor,
        ledger_cash,
        expected_cash,
        (margin_refids, set(lots.keys()), settled_refids),
    )
    _require(local_tradespot.keys() == native_tradespot.keys(), "unattributed_trade_legs")
    for (_, asset), leg in local_tradespot.items():
        expected_cash[asset] += leg.amount - leg.fee
    pos_comparisons, pos_mismatch = _finalize_lots_and_positions(lots, replay.current)
    cash_comparisons = tuple(
        CashComparison(k, expected_cash[k], ledger_cash[k], actual_cash[k]) for k in expected_cash
    )
    charges = tuple(sorted(charge_deltas.items()))
    if local_tradespot != native_tradespot:
        return MarginResult(
            "mismatched", "execution_ledger_mismatch", cash_comparisons, pos_comparisons, charges
        )
    if pos_mismatch:
        return MarginResult(
            "mismatched", "gross_position_mismatch", cash_comparisons, pos_comparisons, charges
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
            fills, explicit settlement links and non-posting observations.

    Returns:
        ``matched`` only when every proof and independent cash/position comparison
        agrees; ``mismatched`` on a certified economic or gross-position difference;
        ``incomplete`` whenever any required proof, link, basis or count is missing.
    """
    try:
        with localcontext(Context(prec=160, traps=[Inexact])):
            return _compare_margin(replay)
    except _IncompleteMarginError as exc:
        return MarginResult(
            "incomplete",
            exc.reason,
            withdraw_prior_authority=exc.withdraw_authority,
        )
