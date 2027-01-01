"""Bind sealed Kraken account and ledger evidence to the offline cash comparison."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from typing import Literal
from typing import cast

from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashComparison
from snapper.application.portfolio.margin_cash_replay import CashCut
from snapper.application.portfolio.margin_cash_replay import CashFill
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashPosting
from snapper.application.portfolio.margin_cash_replay import CashRange
from snapper.application.portfolio.margin_cash_replay import CashReplay
from snapper.application.portfolio.margin_cash_replay import CashResult
from snapper.application.portfolio.margin_cash_replay import CashTradeGroup
from snapper.application.portfolio.margin_cash_replay import evaluate_cash_replay
from snapper.application.portfolio.margin_ledger_order import order_postings
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_TIME_LEXEME = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_FLEXLINE_TYPES = frozenset({"flexlinetransfer", "flexlineinterest"})


@dataclass(frozen=True)
class LocalCashExecutionRow:
    """An execution with a native instrument and a separately proven trade refid.

    The decimal fields preserve their venue spelling. The caller supplies the
    trade refid and leverage evidence from the execution's provenance.
    """

    wallet_public_id: str
    exchange: str
    mode: str
    scope_sequence: int
    instrument: str
    refid: str | None
    side: str
    size_decimal: str | None
    counter_amount_decimal: str | None
    fee_decimal: str | None
    fee_asset: str
    numeric_provenance: str | None
    leverage: int | None = None
    venue_order_id: str | None = None
    trade_id: str | None = None
    executed_at: datetime | None = None


@dataclass(frozen=True)
class CashCutInput:
    """An exact account snapshot bound to an immutable account observation attempt."""

    wallet_public_id: str
    account_scope: str
    certificate_id: str
    time_text: str
    source_watermark: int
    balances: tuple[CashBalance, ...]
    attempt_id: str
    flat_confirmed: bool
    open_orders_absent: bool
    liabilities_absent: bool
    certified: bool


@dataclass(frozen=True, kw_only=True)
class CashCertificateRequest:
    """Sealed cuts, complete evidence and explicit venue mappings for one interval.

    The cutoff times belong to the window proof and must agree with the cuts.
    Window history requires a native cursor chain or equivalent sealed proof.
    A legacy offset count alone cannot provide this proof. Ledger rows can come
    in any order, because their times and running balances prove it. Execution
    rows can include adjacent sequences from the same scope and must retain the
    order of the certified prefix.

    ``execution_leverage_proven`` says that the leverage of every execution comes
    from its stored order. The interval can then contain trades with leverage, and
    it needs no separate proof that it is free of them: each one leaves rows in the
    complete ledger, and rows without their execution are refused.
    """

    anchor: CashCutInput | None
    current: CashCutInput
    anchor_time_text: str
    current_time_text: str
    ledger_rows: tuple[VenueLedgerEntryRecord, ...]
    execution_rows: tuple[LocalCashExecutionRow, ...]
    instrument_assets: Mapping[str, tuple[CashAsset, CashAsset]]
    fee_assets: Mapping[str, CashAsset]
    posting_streams: Mapping[tuple[str, str], str]
    window_history_proven: bool
    anchor_bucket_complete: bool
    anchor_flat_proven: bool
    current_flat_proven: bool
    interval_margin_free_proven: bool
    open_orders_absent: bool
    liabilities_absent: bool
    account_scope_proven: bool
    posting_rules: tuple[CashHalfUpPolicy, ...] = ()
    execution_leverage_proven: bool = False
    trade_groups: tuple[CashTradeGroup, ...] = ()


@dataclass(frozen=True)
class CashCutCertificate:
    """The cash verdict and the exact cuts and attempt IDs supporting it."""

    status: Literal["matched", "mismatched", "incomplete"]
    reason: str | None
    anchor_certificate_id: str | None
    current_certificate_id: str
    anchor_attempt_id: str | None
    current_attempt_id: str
    source_watermark: int
    venue_ledger_ids: tuple[str, ...]
    comparisons: tuple[CashComparison, ...]

    def __post_init__(self) -> None:
        """Enforce the result invariants when certificates are constructed."""
        if self.status == "matched" and self.reason is not None:
            raise ValueError("A matched cash certificate cannot carry a refusal reason")
        if self.status == "incomplete" and self.comparisons:
            raise ValueError("An incomplete cash certificate cannot carry comparisons")


class _IncompleteError(Exception):
    """The evidence cannot support this cash comparison."""


def _require(proven: bool, reason: str) -> None:
    """Refuse an unproven condition with a stable reason."""
    if not proven:
        raise _IncompleteError(reason)


def _required_text(value: str | None, reason: str) -> str:
    """Require nonempty, unpadded evidence and preserve its exact spelling."""
    if not isinstance(value, str) or not value or value != value.strip():
        raise _IncompleteError(reason)
    return value


def _time(text: str) -> Decimal:
    """Read an exact timestamp using the replay's bounded plain-decimal grammar."""
    _require(
        isinstance(text, str) and len(text) <= 64 and _TIME_LEXEME.fullmatch(text) is not None,
        "invalid_decimal",
    )
    return Decimal(text)


def _check_proofs(request: CashCertificateRequest, anchor: CashCutInput) -> None:
    """Verify affirmative account, range and cut evidence before replay."""
    current = request.current
    for flags, reason in (
        ((request.window_history_proven,), "window_history_unproven"),
        ((request.anchor_bucket_complete,), "anchor_bucket_incomplete"),
        ((request.account_scope_proven,), "account_scope_unproven"),
        ((anchor.certified, current.certified), "uncertified_cut"),
        (
            (request.open_orders_absent, anchor.open_orders_absent, current.open_orders_absent),
            "open_orders_not_excluded",
        ),
        (
            (request.liabilities_absent, anchor.liabilities_absent, current.liabilities_absent),
            "liabilities_not_excluded",
        ),
        ((request.anchor_flat_proven, anchor.flat_confirmed), "anchor_not_flat"),
        ((request.current_flat_proven, current.flat_confirmed), "current_not_flat"),
        (
            (
                request.interval_margin_free_proven is True
                or request.execution_leverage_proven is True,
            ),
            "interval_margin_not_excluded",
        ),
    ):
        _require(all(flag is True for flag in flags), reason)
    _required_text(anchor.attempt_id, "missing_anchor_attempt_id")
    _required_text(current.attempt_id, "missing_current_attempt_id")
    _require(
        (anchor.wallet_public_id, anchor.account_scope)
        == (current.wallet_public_id, current.account_scope),
        "account_scope_mismatch",
    )


def _cut(cut: CashCutInput) -> CashCut:
    """Project a verified cut into replay's inventory and watermark type."""
    _require(type(cut.source_watermark) is int and cut.source_watermark >= 0, "invalid_watermark")
    return CashCut(
        wallet_public_id=cut.wallet_public_id,
        account_scope=cut.account_scope,
        certificate_id=cut.certificate_id,
        time_text=cut.time_text,
        source_watermark=cut.source_watermark,
        balances=cut.balances,
        certified=cut.certified,
        flat_confirmed=cut.flat_confirmed,
    )


def _unique_ledger_rows(
    rows: tuple[VenueLedgerEntryRecord, ...],
) -> tuple[VenueLedgerEntryRecord, ...]:
    """Keep first-seen native versions and allow repeat observations of identical content."""
    first_by_id: dict[str, VenueLedgerEntryRecord] = {}
    for row in rows:
        first = first_by_id.setdefault(row.venue_ledger_id, row)
        if first is not row:
            observed_again = replace(
                row, observed_at=first.observed_at, observation_id=first.observation_id
            )
            _require(observed_again == first, "source_version_conflict")
    return tuple(first_by_id.values())


def _postings(
    request: CashCertificateRequest, anchor: CashCutInput, start: Decimal, end: Decimal
) -> tuple[CashPosting, ...]:
    """Select the half-open ledger window and put its postings in the order they happened."""
    selected = [
        row
        for row in _unique_ledger_rows(request.ledger_rows)
        if start < _time(row.ledger_time_text) <= end
        and not is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass)
    ]
    streams = request.posting_streams
    totals = {
        balance.asset.asset: balance.total_text
        for balance in anchor.balances
        if streams.get((balance.asset.aclass, balance.asset.asset)) == balance.asset.stream
    }
    postings: list[CashPosting] = []
    for row in order_postings(selected, totals):
        _require(row.ledger_type not in _FLEXLINE_TYPES, "flexline_posting_unsupported")
        stream = streams.get((row.aclass, row.asset))
        postings.append(CashPosting(_required_text(stream, "unmapped_posting_stream"), row))
    return tuple(postings)


def _fill(row: LocalCashExecutionRow, request: CashCertificateRequest) -> CashFill:
    """Map an execution using explicit asset identities and exact venue amounts."""
    side = row.side
    if side != "buy" and side != "sell":
        raise _IncompleteError("invalid_side")
    _require(row.numeric_provenance == "venue_raw", "unproven_numeric_source")
    refid = _required_text(row.refid, "missing_trade_refid")
    size = _required_text(row.size_decimal, "missing_size_decimal")
    cost = _required_text(row.counter_amount_decimal, "missing_counter_amount_decimal")
    fee = _required_text(row.fee_decimal, "missing_fee_decimal")
    pair = request.instrument_assets.get(row.instrument)
    if pair is None:
        raise _IncompleteError("unmapped_instrument_asset")
    fee_asset = request.fee_assets.get(row.fee_asset)
    if fee_asset is None:
        raise _IncompleteError("unmapped_fee_asset")
    base, quote = pair
    return CashFill(
        wallet_public_id=row.wallet_public_id,
        scope_sequence=row.scope_sequence,
        refid=refid,
        base=base,
        quote=quote,
        side=cast(Literal["buy", "sell"], side),
        size_text=size,
        counter_amount_text=cost,
        fee_text=fee,
        fee_asset=fee_asset,
        leverage=row.leverage,
    )


def _fills(
    request: CashCertificateRequest, anchor: CashCut, current: CashCut
) -> tuple[CashFill, ...]:
    """Keep just the selected prefix in source order for replay's coverage check."""
    scope = anchor.wallet_public_id, "kraken", "live"
    fills: list[CashFill] = []
    for row in request.execution_rows:
        _require((row.wallet_public_id, row.exchange, row.mode) == scope, "foreign_fill")
        _require(type(row.scope_sequence) is int and row.scope_sequence > 0, "execution_gap")
        if anchor.source_watermark < row.scope_sequence <= current.source_watermark:
            fills.append(_fill(row, request))
    return tuple(fills)


def _build_replay(request: CashCertificateRequest) -> CashReplay:
    """Bind the window, cuts and execution prefix before invoking replay."""
    anchor = request.anchor
    if anchor is None:
        raise _IncompleteError("missing_anchor")
    _check_proofs(request, anchor)
    start, end = _time(request.anchor_time_text), _time(request.current_time_text)
    _require(0 <= start < end, "invalid_cut_order")
    _require(
        (start, end) == (_time(anchor.time_text), _time(request.current.time_text)),
        "cut_time_mismatch",
    )
    opening, closing = _cut(anchor), _cut(request.current)
    postings = _postings(request, anchor, start, end)
    interval = CashRange(
        anchor_certificate_id=opening.certificate_id,
        current_certificate_id=closing.certificate_id,
        venue_ledger_ids=tuple(posting.entry.venue_ledger_id for posting in postings),
        certified=request.window_history_proven,
        margin_free=request.interval_margin_free_proven,
        posting_rules=request.posting_rules,
        leverage_proven=request.execution_leverage_proven,
    )
    return CashReplay(
        opening,
        closing,
        interval,
        postings,
        _fills(request, opening, closing),
        request.trade_groups,
    )


def certify_cash_cut(request: CashCertificateRequest) -> CashCutCertificate:
    """Compare the cash interval and return the evidence identities for dispatch.

    Args:
        request: Sealed cuts, ledger rows and ordered execution evidence, explicit
            asset/stream mappings, and affirmative proof flags for the interval.

    Returns:
        CashCutCertificate carrying the replay status, refusal reason when
        incomplete or mismatched, attempt and certificate IDs, watermark,
        selected ledger manifest, and per-asset comparisons.
    """
    try:
        replay = _build_replay(request)
    except _IncompleteError as exc:
        result = CashResult("incomplete", str(exc))
        ledger_ids: tuple[str, ...] = ()
    else:
        result = evaluate_cash_replay(replay)
        ledger_ids = replay.interval.venue_ledger_ids
    return CashCutCertificate(
        status=result.status,
        reason=result.reason,
        anchor_certificate_id=request.anchor.certificate_id if request.anchor is not None else None,
        current_certificate_id=request.current.certificate_id,
        anchor_attempt_id=request.anchor.attempt_id if request.anchor is not None else None,
        current_attempt_id=request.current.attempt_id,
        source_watermark=request.current.source_watermark,
        venue_ledger_ids=ledger_ids,
        comparisons=result.comparisons,
    )
