"""Shared SQLite and PostgreSQL checks for stored Kraken cash reconciliation evidence.

These checks guard the shape of immutable cuts and certificates. Exact decimal
parsing, source lineage, authority and revocation belong to the application.
"""

from sqlalchemy import CheckConstraint
from sqlalchemy import UniqueConstraint
from sqlalchemy.schema import Constraint


def margin_cash_cut_constraints() -> tuple[CheckConstraint, ...]:
    """Define the durable shape of a certified cash cut.

    Returns:
        Unbound checks for the model or migration to attach to its table.
    """
    return (
        CheckConstraint(
            "exchange IS NOT NULL AND exchange = 'kraken' "
            "AND mode IS NOT NULL AND mode = 'live'",
            name="ck_margin_cash_cut_route",
        ),
        CheckConstraint(
            "wallet_public_id IS NOT NULL AND method_config_public_id IS NOT NULL "
            "AND method_config_revision_id IS NOT NULL AND opening_generation_public_id IS NOT NULL "
            "AND credential_public_id IS NOT NULL AND credential_timestamp IS NOT NULL "
            "AND venue_account_state_public_id IS NOT NULL AND terminal_receipt_id IS NOT NULL",
            name="ck_margin_cash_cut_source",
        ),
        CheckConstraint(
            "account_scope IS NOT NULL AND length(trim(account_scope)) > 0 "
            "AND account_scope = trim(account_scope)",
            name="ck_margin_cash_cut_scope",
        ),
        CheckConstraint(
            "venue_account_observation_id IS NOT NULL AND venue_account_observation_id > 0 "
            "AND venue_account_observation_id = CAST(venue_account_observation_id AS BIGINT)",
            name="ck_margin_cash_cut_attempt",
        ),
        CheckConstraint(
            "cutoff_text IS NOT NULL AND length(trim(cutoff_text)) > 0 "
            "AND cutoff_text = trim(cutoff_text)",
            name="ck_margin_cash_cut_cutoff",
        ),
        CheckConstraint(
            "source_watermark IS NOT NULL AND source_watermark >= 0 "
            "AND source_watermark = CAST(source_watermark AS BIGINT)",
            name="ck_margin_cash_cut_watermark",
        ),
        CheckConstraint(
            "source_chain_tip IS NOT NULL AND length(source_chain_tip) = 64 "
            "AND source_chain_tip = lower(source_chain_tip) "
            "AND source_chain_tip = trim(source_chain_tip)",
            name="ck_margin_cash_cut_chain_tip",
        ),
        CheckConstraint(
            "balances_json IS NOT NULL AND length(trim(balances_json)) > 0",
            name="ck_margin_cash_cut_balances",
        ),
        CheckConstraint(
            "is_opening IS NOT NULL AND is_opening IN (FALSE, TRUE)",
            name="ck_margin_cash_cut_kind",
        ),
    )


def margin_cash_certificate_constraints() -> tuple[Constraint, ...]:
    """Define the durable shape of a cash comparison certificate.

    Returns:
        Unbound constraints for the model or migration to attach to its table.
    """
    return (
        UniqueConstraint(
            "opening_cut_public_id",
            "closing_cut_public_id",
            name="uq_margin_cash_certificate_cut_pair",
        ),
        CheckConstraint(
            "opening_cut_public_id IS NOT NULL AND closing_cut_public_id IS NOT NULL "
            "AND opening_cut_public_id <> closing_cut_public_id",
            name="ck_margin_cash_certificate_cuts",
        ),
        CheckConstraint(
            "method_config_public_id IS NOT NULL AND authoritative_until IS NOT NULL",
            name="ck_margin_cash_certificate_authority",
        ),
        CheckConstraint(
            "native_manifest_ref IS NOT NULL AND length(trim(native_manifest_ref)) > 0 "
            "AND native_manifest_ref = trim(native_manifest_ref)",
            name="ck_margin_cash_certificate_manifest",
        ),
        CheckConstraint(
            "evaluation_status IS NOT NULL AND evaluation_status IN ('matched', 'mismatched')",
            name="ck_margin_cash_certificate_status",
        ),
    )
