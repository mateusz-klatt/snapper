"""Bound the causes that Kraken cash capture may expose to operators."""

CONTRADICTORY_MARGIN_CASH_REASONS = frozenset(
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
        "invalid_consolidated_trade_evidence",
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

DEFERRED_MARGIN_CASH_REASONS = frozenset(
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

PUBLIC_MARGIN_CASH_REASONS = CONTRADICTORY_MARGIN_CASH_REASONS | DEFERRED_MARGIN_CASH_REASONS


def public_margin_cash_reason(reason: str) -> str:
    """Use a known reason code, or a generic failure for all other input.

    Args:
        reason: Cause reported by the cash capture or verification step.

    Returns:
        A bounded public reason suitable for the reconciliation read surface.
    """
    return reason if reason in PUBLIC_MARGIN_CASH_REASONS else "observation_failed"
