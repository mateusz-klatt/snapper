"""Publish a weak Kraken reconciliation only for the poll that actually failed.

A fresh poll replaces the physical account row but can leave an older cash
certificate authoritative. Recheck that certificate under the writer fences
before consuming the poll's reconciliation identity.
"""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.margin_cash_lineage import validate_margin_cash_lineage
from snapper.application.portfolio.reconciliation_view import PORTFOLIO_RECONCILIATION_STALE_AFTER
from snapper.application.portfolio.reconciliation_view import _evaluation_for_observation
from snapper.data import repository as repository_module
from snapper.data.margin_cash_verdict_store import load_margin_cash_read_authority
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import Wallet
from snapper.data.models import is_open_ended_version
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _PortfolioReconciliationWriteContext
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow

_CONTRADICTORY_REASONS = frozenset(
    {
        "account_capture_checks_failed",
        "account_capture_credit_not_excluded",
        "account_capture_open_orders_not_excluded",
        "account_capture_position_not_flat",
        "ambiguous_trade_legs",
        "balance_scale_mismatch",
        "cash_account_holds_disagree",
        "cash_account_native_totals_disagree",
        "cash_checkpoint_source_revoked",
        "cash_loan_baseline_scope_mismatch",
        "cash_loan_credit_not_excluded",
        "cash_loan_posting_seen",
        "cash_opening_ledger_balance_mismatch",
        "credit_line_unsupported",
        "credit_used",
        "duplicate_balance",
        "flexline_posting_unsupported",
        "inventory_coverage",
        "margin_conversion_rate_unproven",
        "margin_conversion_unproven",
        "margin_execution",
        "margin_fill_order_unproven",
        "margin_not_excluded",
        "margin_partial_close_unproven",
        "margin_position_open",
        "margin_rollover_unproven",
        "margin_split_opening_unproven",
        "margin_third_asset_conversion_unproven",
        "open_orders_not_excluded",
        "posting_scale_mismatch",
        "receipt_posting_not_stored",
        "rounding_unproven",
        "source_version_conflict",
        "stored_posting_missing",
        "unattributed_trade_legs",
        "unknown_asset",
        "unsupported_asset_class",
        "unsupported_posting",
        "unsupported_result_asset",
        "window_chain_overlap_mismatch",
    }
)

_PUBLIC_REASONS = _CONTRADICTORY_REASONS | frozenset(
    {
        "awaiting_closing_capture",
        "balances_unavailable",
        "capture_superseded",
        "capture_unavailable",
        "cash_account_balance_not_comparable",
        "cash_account_currency_mapping_unproven",
        "cash_capture_expired",
        "cash_checkpoint_conflict",
        "cash_comparison_unproven",
        "cash_history_gap",
        "cash_loan_baseline_missing",
        "cash_loan_history_unproven",
        "cash_loan_observation_expired",
        "cash_native_history_unproven",
        "cash_opening_scope_changed",
        "cash_primary_cut_unproven",
        "cash_write_timed_out",
        "cut_local_prefix_moved",
        "cut_window_before_balance",
        "ledger_backlog",
        "ledger_cursor_gap",
        "ledger_permission_missing",
        "missing_anchor",
        "missing_ledger_receipt",
        "native_cash_asset_catalog_missing",
        "observation_failed",
        "open_orders_unavailable",
        "operator_review_required",
        "order_interrupted_capture",
        "receipt_history_limit_exceeded",
        "receipt_posting_limit_exceeded",
        "settlement_interrupted",
        "stored_posting_limit_exceeded",
        "trade_balance_unavailable",
        "window_chain_gap",
        "window_history_unproven",
        "witness_outside_window",
    }
)


@dataclass(frozen=True, slots=True)
class MarginCashFallback:
    """Identify the account poll and exact operator configuration that requested a check."""

    wallet_public_id: str
    state_id: int
    session_id: str
    sequence_id: int
    method_config_public_id: str
    method_config_revision_id: int
    reason: str


@dataclass(frozen=True, slots=True)
class PreservedMarginCashVerdict:
    """An accepted refusal whose predecessor still has usable authority."""

    observation_id: int


def _eligible(request: MarginCashFallback, evaluated_at: datetime) -> bool:
    """Reject ambiguous IDs before selecting a lock or an evaluation key."""
    numbers = (request.state_id, request.sequence_id, request.method_config_revision_id)
    if evaluated_at.utcoffset() is None or any(type(n) is not int or n <= 0 for n in numbers):
        return False
    try:
        return str(UUID(request.wallet_public_id)) == request.wallet_public_id
    except ValueError:
        return False


def _incomplete(
    request: MarginCashFallback, evaluated_at: datetime
) -> PortfolioReconciliationEvaluationRow:
    """Keep provenance on the tuple and never attach evidence to a weak observation."""
    return {
        "wallet_public_id": request.wallet_public_id,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "evaluation_status": "incomplete",
        "venue_account_state_public_id": None,
        "venue_account_observation_id": None,
        "account_authoritative_until": None,
        "source_watermark_kind": None,
        "source_watermark": None,
        "anchor_public_id": None,
        "expected_json": None,
        "actual_json": None,
        "difference_json": None,
        "tolerance_json": None,
        "error": request.reason if request.reason in _PUBLIC_REASONS else "observation_failed",
        "session_id": request.session_id,
        "sequence_id": request.sequence_id,
        "bus_time": evaluated_at,
    }


async def _current_poll(
    session: AsyncSession,
    request: MarginCashFallback,
    context: _PortfolioReconciliationWriteContext,
    evaluated_at: datetime,
) -> bool:
    """Pin the one active account row and check its actual attempt, including failed polls."""
    config = context.config
    if config is None or (config.method, config.public_id, config.id) != (
        "margin_ledger_replay",
        request.method_config_public_id,
        request.method_config_revision_id,
    ):
        return False
    query = (
        select(VenueAccountState)
        .join(Wallet, Wallet.public_id == VenueAccountState.wallet_public_id)
        .where(
            where_current_revision(Wallet.known_to),
            Wallet.is_paper.is_(False),
            VenueAccountState.wallet_public_id == request.wallet_public_id,
            VenueAccountState.exchange == "kraken",
            VenueAccountState.mode == "live",
            where_current_revision(VenueAccountState.known_to),
        )
        .limit(2)
        .with_for_update(read=True)
    )
    rows = (await session.scalars(query)).all()
    if len(rows) != 1:
        return False
    state = rows[0]
    key = request.session_id, request.sequence_id
    if state.id != request.state_id or (state.session_id, state.sequence_id) != key:
        return False
    attempt = await session.get(VenueAccountObservation, state.current_attempt_observation_id)
    return (
        attempt is not None
        and is_open_ended_version(attempt.known_to)
        and (attempt.wallet_public_id, attempt.exchange, attempt.mode)
        == (request.wallet_public_id, "kraken", "live")
        and (attempt.session_id, attempt.sequence_id) == key
        and config.timestamp <= attempt.timestamp <= state.timestamp <= evaluated_at
    )


async def _current_certified_verdict_id(
    session: AsyncSession,
    context: _PortfolioReconciliationWriteContext,
    evaluated_at: datetime,
) -> int | None:
    """Identify a full outcome whose certificate remains authoritative."""
    state = context.existing
    if state is None or state.current_evaluation_status not in ("matched", "mismatched"):
        return None
    current = await session.get(PortfolioReconciliationObservation, state.current_observation_id)
    if current is None:
        raise RuntimeError("Missing current margin reconciliation observation")
    row = SQLAlchemyRepository._portfolio_reconciliation_lineage_observation_to_row(current)
    authority = await load_margin_cash_read_authority(
        session, current.margin_certificate_public_id, context.config, lock_credential=True
    )
    validate_margin_cash_lineage(
        _evaluation_for_observation(current.id, [row]),
        authority.lineage,
        active_config_public_id=authority.active_config_public_id,
        active_config_revision_id=authority.active_config_revision_id,
    )
    if (
        current.account_authoritative_until is not None
        and evaluated_at <= current.account_authoritative_until
        and evaluated_at - state.timestamp <= PORTFOLIO_RECONCILIATION_STALE_AFTER
        and authority.opening_is_current
        and authority.credential_is_current
        and authority.source_is_current
    ):
        return current.id
    return None


async def record_margin_cash_fallback(
    repository: SQLAlchemyRepository, request: MarginCashFallback, evaluated_at: datetime
) -> PortfolioReconciliationEvaluationRow | PreservedMarginCashVerdict | None:
    """Record an incomplete check unless superseded or covered by a current verdict.

    Args:
        repository: Executor repository holding account and reconciliation state.
        request: Original poll, method revision and bounded reason code.
        evaluated_at: Aware evaluation time for this failed attempt.

    Returns:
        The committed evaluation, the preserved predecessor of an eligible refusal,
        or None if the poll was discarded.

    Raises:
        RuntimeError: When the repository detects inconsistent predecessor evidence.
        TimeoutError: When the write exceeds the one-second wallet lock budget.
    """
    if not _eligible(request, evaluated_at):
        return None
    evaluation = _incomplete(request, evaluated_at)
    key = request.wallet_public_id, "kraken", "live"
    lock = repository._portfolio_reconciliation_locks.setdefault(key, asyncio.Lock())
    async with (
        asyncio.timeout(repository_module.MARGIN_CASH_WRITE_TIMEOUT_S),
        lock,
        repository.session() as session,
    ):
        context = await repository._load_portfolio_reconciliation_write_context(
            session, evaluation, lock_execution=True
        )
        if not await _current_poll(session, request, context, evaluated_at):
            return None
        if repository._portfolio_reconciliation_evaluation_is_stale(context.existing, evaluation):
            return None
        if await repository._find_portfolio_reconciliation_replay(session, evaluation) is not None:
            return None
        verdict_id = await _current_certified_verdict_id(session, context, evaluated_at)
        if verdict_id is not None and request.reason not in _CONTRADICTORY_REASONS:
            return PreservedMarginCashVerdict(verdict_id)
        await repository._write_locked_portfolio_reconciliation(session, evaluation, context)
        await session.commit()
        return evaluation
