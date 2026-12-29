"""Persistence checks for full and weak Kraken margin cash verdicts.

The database guards the evidence shape and the certificate reference. The
writer validates the exact cut, configuration and source lineage before the
observation and its state become durable.
"""

import sqlalchemy as sa
from alembic import op
from alembic.operations import BatchOperations
from sqlalchemy.dialects import postgresql

MARGIN_CASH_OBSERVATION_CERTIFICATE_FK = "fk_portfolio_recon_obs_margin_certificate"
MARGIN_CASH_OBSERVATION_CERTIFICATE_CHECK = "ck_portfolio_recon_obs_margin_certificate"
MARGIN_CASH_CERTIFICATE_TABLE = "portfolio_margin_cash_certificates"
MARGIN_CASH_CERTIFICATE_COLUMN = "margin_certificate_public_id"

_OBSERVATIONS = "portfolio_reconciliation_observations"
_STATES = "portfolio_reconciliation_states"
_OBSERVATION_METHOD_STATUS = "ck_portfolio_recon_obs_method_status"
_OBSERVATION_NONFULL_EVIDENCE = "ck_portfolio_recon_obs_nonfull_method_evidence"
_STATE_METHOD_STATUS = "ck_portfolio_recon_states_method_status"
_STATE_NONFULL_EVIDENCE = "ck_portfolio_recon_states_nonfull_method_evidence"
_KNOWN_STATUSES = "('matched', 'mismatched', 'incomplete', 'unsupported', 'error')"
_FULL_STATUSES = "('matched', 'mismatched')"
_REASON_REQUIRED = "error IS NOT NULL AND LENGTH(TRIM(error)) > 0"
_OBSERVATION_EVIDENCE_ABSENT = (
    "venue_account_state_public_id IS NULL AND venue_account_observation_id IS NULL AND "
    "account_authoritative_until IS NULL AND source_watermark_kind IS NULL AND "
    "source_watermark IS NULL AND anchor_public_id IS NULL AND expected_json IS NULL AND "
    "actual_json IS NULL AND difference_json IS NULL AND tolerance_json IS NULL"
)
_OBSERVATION_LEGACY_EVIDENCE_ABSENT = (
    f"{_OBSERVATION_EVIDENCE_ABSENT} AND "
    "resulting_full_mismatch_count = 0 AND drift_episode_public_id IS NULL"
)
_STATE_EVIDENCE_ABSENT = (
    "last_full_observation_id IS NULL AND last_full_outcome IS NULL AND "
    "detail_source_observation_id IS NULL AND consecutive_full_mismatches = 0 AND "
    "open_drift_episode_public_id IS NULL AND anchor_public_id IS NULL AND "
    "venue_account_state_public_id IS NULL AND venue_account_observation_id IS NULL AND "
    "source_watermark_kind IS NULL AND source_watermark IS NULL AND expected_json IS NULL AND "
    "actual_json IS NULL AND difference_json IS NULL AND tolerance_json IS NULL AND "
    "reconciled_at IS NULL AND authoritative_until IS NULL"
)
_MARGIN_FULL_BOUNDARY = (
    "exchange = 'kraken' AND anchor_public_id IS NOT NULL "
    "AND source_watermark_kind IS NOT NULL AND source_watermark_kind = 'scope_sequence' "
    "AND source_chain_tip IS NOT NULL"
)


def _method_status(status_column: str, *, margin_is_error_only: bool) -> str:
    """Keep legacy method status sets available for safe reversion."""
    margin_status = (
        f"{status_column} = 'error'"
        if margin_is_error_only
        else f"{status_column} IN {_KNOWN_STATUSES}"
    )
    return (
        f"method IS NOT NULL AND {status_column} IS NOT NULL AND ("
        "(method IN ('futures_position', 'spot_execution_replay') AND "
        f"{status_column} IN {_KNOWN_STATUSES}) OR "
        f"(method = 'margin_ledger_replay' AND {margin_status}) OR "
        f"(method = 'unclassified' AND {status_column} IN ('incomplete', 'error')))"
    )


def _legacy_evidence(evidence_absent: str) -> str:
    """Keep the original non-full margin and unclassified rules for reversion."""
    return (
        "method IS NOT NULL AND (method IN ('futures_position', 'spot_execution_replay') OR ("
        "method IN ('margin_ledger_replay', 'unclassified') AND "
        f"{evidence_absent}))"
    )


_LEGACY_OBSERVATION_CHECKS = (
    (
        _OBSERVATION_METHOD_STATUS,
        _method_status("evaluation_status", margin_is_error_only=True),
    ),
    (_OBSERVATION_NONFULL_EVIDENCE, _legacy_evidence(_OBSERVATION_LEGACY_EVIDENCE_ABSENT)),
)
_LEGACY_STATE_CHECKS = (
    (
        _STATE_METHOD_STATUS,
        _method_status("current_evaluation_status", margin_is_error_only=True),
    ),
    (_STATE_NONFULL_EVIDENCE, _legacy_evidence(_STATE_EVIDENCE_ABSENT)),
)

MARGIN_CASH_OBSERVATION_CHECKS = (
    (
        _OBSERVATION_METHOD_STATUS,
        _method_status("evaluation_status", margin_is_error_only=False),
    ),
    (
        _OBSERVATION_NONFULL_EVIDENCE,
        (
            "method IS NOT NULL AND (method IN ('futures_position', 'spot_execution_replay') OR "
            f"(method = 'unclassified' AND {_OBSERVATION_LEGACY_EVIDENCE_ABSENT}) OR "
            "(method = 'margin_ledger_replay' AND "
            f"(evaluation_status IN {_FULL_STATUSES} OR "
            f"({_OBSERVATION_EVIDENCE_ABSENT} AND source_chain_tip IS NULL AND {_REASON_REQUIRED}))))"
        ),
    ),
    (
        MARGIN_CASH_OBSERVATION_CERTIFICATE_CHECK,
        (
            f"(method = 'margin_ledger_replay' AND evaluation_status IN {_FULL_STATUSES} AND "
            f"{MARGIN_CASH_CERTIFICATE_COLUMN} IS NOT NULL AND {_MARGIN_FULL_BOUNDARY}) OR "
            f"((method != 'margin_ledger_replay' OR evaluation_status NOT IN {_FULL_STATUSES}) AND "
            f"{MARGIN_CASH_CERTIFICATE_COLUMN} IS NULL)"
        ),
    ),
)
"""Constraints shared by the migration and current observation metadata."""

MARGIN_CASH_STATE_CHECKS = (
    (
        _STATE_METHOD_STATUS,
        _method_status("current_evaluation_status", margin_is_error_only=False),
    ),
    (
        _STATE_NONFULL_EVIDENCE,
        (
            "method IS NOT NULL AND (method IN ('futures_position', 'spot_execution_replay') OR "
            f"(method = 'unclassified' AND {_STATE_EVIDENCE_ABSENT}) OR "
            "(method = 'margin_ledger_replay' AND "
            f"(current_evaluation_status IN {_FULL_STATUSES} OR ({_REASON_REQUIRED})) AND "
            f"((last_full_outcome IS NOT NULL AND {_MARGIN_FULL_BOUNDARY}) OR "
            f"({_STATE_EVIDENCE_ABSENT} AND source_chain_tip IS NULL))))"
        ),
    ),
)
"""Constraints shared by the migration and current state metadata."""


def _drop_checks(batch: BatchOperations, checks: tuple[tuple[str, str], ...]) -> None:
    """Remove named checks from the active batch without touching other rules."""
    for name, _ in checks:
        batch.drop_constraint(name, type_="check")


def _create_checks(batch: BatchOperations, checks: tuple[tuple[str, str], ...]) -> None:
    """Install named checks on the active batch."""
    for name, condition in checks:
        batch.create_check_constraint(name, condition)


def upgrade_margin_cash_verdict_schema() -> None:
    """Add the observation certificate and admit certified margin verdicts."""
    with op.batch_alter_table(_OBSERVATIONS) as batch:
        batch.add_column(
            sa.Column(
                MARGIN_CASH_CERTIFICATE_COLUMN,
                sa.String(36).with_variant(postgresql.UUID(as_uuid=False), "postgresql"),
                nullable=True,
            )
        )
        batch.create_foreign_key(
            MARGIN_CASH_OBSERVATION_CERTIFICATE_FK,
            MARGIN_CASH_CERTIFICATE_TABLE,
            [MARGIN_CASH_CERTIFICATE_COLUMN],
            ["public_id"],
        )
        _drop_checks(batch, _LEGACY_OBSERVATION_CHECKS)
        _create_checks(batch, MARGIN_CASH_OBSERVATION_CHECKS)
    with op.batch_alter_table(_STATES) as batch:
        _drop_checks(batch, _LEGACY_STATE_CHECKS)
        _create_checks(batch, MARGIN_CASH_STATE_CHECKS)


def _require_legacy_history() -> None:
    """Refuse downgrade before DDL if any observation or state would lose evidence."""
    if op.get_context().as_sql:
        raise RuntimeError("Margin cash verdict downgrade requires an online history check")
    bind = op.get_bind()
    for table, checks in (
        (_OBSERVATIONS, _LEGACY_OBSERVATION_CHECKS),
        (_STATES, _LEGACY_STATE_CHECKS),
    ):
        incompatible = " OR ".join(f"NOT ({condition})" for _, condition in checks)
        if table == _OBSERVATIONS:
            incompatible = f"{MARGIN_CASH_CERTIFICATE_COLUMN} IS NOT NULL OR {incompatible}"
        if bind.execute(sa.text(f"SELECT 1 FROM {table} WHERE {incompatible} LIMIT 1")).first():
            raise RuntimeError(f"Margin cash verdict downgrade refused by {table} history")


def downgrade_margin_cash_verdict_schema() -> None:
    """Restore legacy constraints only when all retained history still fits."""
    _require_legacy_history()
    with op.batch_alter_table(_STATES) as batch:
        _drop_checks(batch, MARGIN_CASH_STATE_CHECKS)
        _create_checks(batch, _LEGACY_STATE_CHECKS)
    with op.batch_alter_table(_OBSERVATIONS) as batch:
        _drop_checks(batch, MARGIN_CASH_OBSERVATION_CHECKS)
        batch.drop_constraint(MARGIN_CASH_OBSERVATION_CERTIFICATE_FK, type_="foreignkey")
        batch.drop_column(MARGIN_CASH_CERTIFICATE_COLUMN)
        _create_checks(batch, _LEGACY_OBSERVATION_CHECKS)
