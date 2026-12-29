"""Reconciliation verdict metadata, migration and fail-closed persistence tests."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from io import StringIO
from typing import cast
from uuid import UUID

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError

from snapper.application.portfolio.reconciliation_invariants import (
    validate_portfolio_reconciliation_evaluation_config,
)
from snapper.application.portfolio.reconciliation_invariants import (
    validate_portfolio_reconciliation_observation_lineage,
)
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_CERTIFICATE_TABLE
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_OBSERVATION_CERTIFICATE_FK
from snapper.data.margin_cash_verdict_schema import downgrade_margin_cash_verdict_schema
from snapper.data.margin_cash_verdict_schema import upgrade_margin_cash_verdict_schema
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import UUIDColumn
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.repository_types import PortfolioReconciliationLineageObservationRow
from snapper.data.repository_types import PortfolioReconciliationMethodConfigRow
from snapper.data.repository_types import PortfolioReconciliationStateRow

_WALLET = str(UUID(int=1))
_SESSION = str(UUID(int=2))
_CERTIFICATE = str(UUID(int=3))
_ANCHOR = str(UUID(int=4))
_ACCOUNT_STATE = str(UUID(int=5))
_EPISODE = str(UUID(int=6))
_NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
_UNTIL = _NOW + timedelta(minutes=5)
_FULL_EVIDENCE: dict[str, object] = {
    "anchor_public_id": _ANCHOR,
    "venue_account_state_public_id": _ACCOUNT_STATE,
    "venue_account_observation_id": 88,
    "source_watermark_kind": "scope_sequence",
    "source_watermark": 0,
    "source_chain_tip": "a" * 64,
    "expected_json": "{}",
    "actual_json": "{}",
    "difference_json": "{}",
    "tolerance_json": "{}",
}
_CONFIG: PortfolioReconciliationMethodConfigRow = {
    "wallet_public_id": _WALLET,
    "exchange": "kraken",
    "mode": "live",
    "method": "margin_ledger_replay",
    "classified_after_observation_id": None,
    "public_id": _ANCHOR,
    "timestamp": _NOW,
    "session_id": _SESSION,
    "sequence_id": 1,
}


@dataclass(frozen=True, slots=True)
class _VerdictDatabase:
    """Direct SQLite access to the actual verdict models."""

    connection: Connection
    observation: sa.Table
    state: sa.Table


@pytest.fixture
def verdict_database() -> Iterator[_VerdictDatabase]:
    """Set up the reconciliation tables and the certificate target key in memory."""
    metadata = sa.MetaData()
    certificate = sa.Table(
        MARGIN_CASH_CERTIFICATE_TABLE,
        metadata,
        sa.Column("public_id", UUIDColumn(), primary_key=True),
    )
    observation = cast(sa.Table, PortfolioReconciliationObservation.__table__).to_metadata(metadata)
    state = cast(sa.Table, PortfolioReconciliationState.__table__).to_metadata(metadata)
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys=ON")
            metadata.create_all(connection)
            connection.execute(certificate.insert().values(public_id=_CERTIFICATE))
            yield _VerdictDatabase(connection, observation, state)
    finally:
        engine.dispose()


def _identity(public_id: str, sequence: int) -> dict[str, object]:
    """Build the common live reconciliation identity and version fields."""
    return {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "session_id": _SESSION,
        "sequence_id": sequence,
        "public_id": public_id,
        "timestamp": _NOW,
        "known_to": KNOWN_TO_MAX,
    }


def _observation(status: str, *, prior_streak: int = 0) -> dict[str, object]:
    """Build one full or weak margin replay observation."""
    full = status in ("matched", "mismatched")
    streak = max(1, prior_streak) if status == "mismatched" else prior_streak
    evidence = (
        {
            **_FULL_EVIDENCE,
            "margin_certificate_public_id": _CERTIFICATE,
            "account_authoritative_until": _UNTIL,
        }
        if full
        else {}
    )
    return {
        **_identity(str(UUID(int=7 if full else 8)), 1 if full else 2),
        **evidence,
        "evaluation_status": status,
        "resulting_full_mismatch_count": streak,
        "drift_episode_public_id": _EPISODE if streak >= 3 else None,
        "error": None if full else "terminal cash cut unavailable",
    }


def _state(current: str, last_full: str | None = None) -> dict[str, object]:
    """Build a state with optional retained full evidence from observation one."""
    full = current in ("matched", "mismatched")
    details = (
        {**_FULL_EVIDENCE, "reconciled_at": _NOW, "authoritative_until": _UNTIL}
        if last_full is not None
        else {}
    )
    streak = (1 if full else 3) if last_full == "mismatched" else 0
    return {
        **_identity(str(UUID(int=9)), 1 if full else 2),
        **details,
        "current_evaluation_status": current,
        "current_observation_id": 1 if full else 2,
        "last_full_observation_id": 1 if last_full is not None else None,
        "last_full_outcome": last_full,
        "detail_source_observation_id": 1 if last_full is not None else None,
        "consecutive_full_mismatches": streak,
        "open_drift_episode_public_id": _EPISODE if streak >= 3 else None,
        "error": None if full else "terminal cash cut unavailable",
    }


@pytest.mark.parametrize("status", ["matched", "mismatched"])
def test_full_margin_verdict_uses_certificate_and_current_detail(
    verdict_database: _VerdictDatabase, status: str
) -> None:
    """Persist full margin verdicts at a certified exact evidence boundary.

    Given: A certificate key and complete cash comparison evidence.
    When: A matched or mismatched verdict is recorded.
    Then: The observation references the certificate and the state names that observation.
    """
    db = verdict_database
    db.connection.execute(db.observation.insert(), _observation(status))
    db.connection.execute(db.state.insert(), _state(status, status))
    assert db.connection.scalar(sa.select(db.observation.c.margin_certificate_public_id)) == (
        _CERTIFICATE
    )
    assert db.connection.scalar(sa.select(db.state.c.detail_source_observation_id)) == 1


@pytest.mark.parametrize("status", ["incomplete", "unsupported", "error"])
def test_weak_margin_verdict_retains_previous_detail_only(
    verdict_database: _VerdictDatabase, status: str
) -> None:
    """A weak attempt keeps old mismatch metadata and carries no fresh full details.

    Given: A full mismatch with an open drift episode.
    When: A later margin attempt is incomplete, unsupported or in error.
    Then: The prior detail pointer and streak are retained without a new certificate link.
    """
    db = verdict_database
    db.connection.execute(db.observation.insert(), _observation("mismatched", prior_streak=3))
    db.connection.execute(db.observation.insert(), _observation(status, prior_streak=3))
    db.connection.execute(db.state.insert(), _state(status, "mismatched"))
    assert (
        db.connection.scalar(
            sa.select(db.observation.c.margin_certificate_public_id).where(
                db.observation.c.evaluation_status == status
            )
        )
        is None
    )
    assert db.connection.execute(
        sa.select(db.state.c.detail_source_observation_id, db.state.c.consecutive_full_mismatches)
    ).one() == (1, 3)


@pytest.mark.parametrize(
    ("status", "change"),
    [
        ("matched", {"margin_certificate_public_id": None}),
        ("matched", {"margin_certificate_public_id": str(UUID(int=19))}),
        ("matched", {"exchange": "other"}),
        ("matched", {"anchor_public_id": None}),
        ("matched", {"actual_json": None}),
        ("matched", {"source_watermark_kind": "other"}),
        ("matched", {"source_chain_tip": None}),
        ("unsupported", {"error": " "}),
        ("incomplete", {"margin_certificate_public_id": _CERTIFICATE}),
        ("incomplete", {"expected_json": "{}"}),
        ("incomplete", {"source_chain_tip": "a" * 64}),
        ("error", {"anchor_public_id": _ANCHOR}),
        ("matched", {"method": "spot_execution_replay"}),
        ("incomplete", {"method": "unclassified", "resulting_full_mismatch_count": 1}),
    ],
)
def test_observation_rejects_missing_or_foreign_verdict_evidence(
    verdict_database: _VerdictDatabase, status: str, change: dict[str, object]
) -> None:
    """Enforce certificate linkage and preserve full versus weak isolation.

    Given: An observation with a missing, foreign, or incorrectly placed evidence field.
    When: It is inserted directly in SQLite.
    Then: A CHECK or the durable certificate foreign key rejects the insert.
    """
    db = verdict_database
    with pytest.raises(IntegrityError):
        db.connection.execute(db.observation.insert(), {**_observation(status), **change})


@pytest.mark.parametrize(
    ("current", "last_full", "change"),
    [
        ("matched", "matched", {"anchor_public_id": None}),
        ("incomplete", "matched", {"source_chain_tip": None}),
        ("unsupported", None, {"error": None}),
        ("incomplete", None, {"source_chain_tip": "a" * 64}),
        ("incomplete", "matched", {"method": "unclassified"}),
    ],
)
def test_state_rejects_incoherent_margin_retention(
    verdict_database: _VerdictDatabase,
    current: str,
    last_full: str | None,
    change: dict[str, object],
) -> None:
    """A weak state may keep its intact certified boundary.

    Given: A state that lacks required boundary metadata or claims uncertified retention.
    When: It is written directly in SQLite.
    Then: The state CHECK rejects it.
    """
    db = verdict_database
    with pytest.raises(IntegrityError):
        db.connection.execute(db.state.insert(), {**_state(current, last_full), **change})


@pytest.mark.parametrize("method", ["futures_position", "spot_execution_replay", "unclassified"])
def test_other_methods_can_still_record_existing_weak_shape(
    verdict_database: _VerdictDatabase, method: str
) -> None:
    """Keep the other reconciliation methods' meaning independent of margin cash.

    Given: An incomplete row without retained evidence under a preexisting method.
    When: The observation and state are written with no margin certificate.
    Then: Both retain their original acceptance rules.
    """
    db = verdict_database
    db.connection.execute(
        db.observation.insert(), {**_observation("incomplete"), "method": method, "error": None}
    )
    db.connection.execute(
        db.state.insert(), {**_state("incomplete"), "method": method, "error": None}
    )


def test_verdict_sqlite_batch_roundtrip_preserves_legacy_rows(
    verdict_database: _VerdictDatabase,
) -> None:
    """Rebuild both SQLite tables across the verdict migration.

    Given: A legacy error-only margin observation and state.
    When: The migration downgrades and then upgrades with SQLite batch DDL.
    Then: Existing rows survive and the restored nullable certificate FK is present.
    """
    db = verdict_database
    db.connection.execute(db.observation.insert(), _observation("error"))
    db.connection.execute(db.state.insert(), {**_state("error"), "error": "legacy placeholder"})
    with Operations.context(MigrationContext.configure(db.connection)):
        downgrade_margin_cash_verdict_schema()
        assert not sa.inspect(db.connection).get_foreign_keys(db.observation.name)
        upgrade_margin_cash_verdict_schema()
    keys = sa.inspect(db.connection).get_foreign_keys(db.observation.name)
    assert [key["name"] for key in keys] == [MARGIN_CASH_OBSERVATION_CERTIFICATE_FK]
    assert db.connection.execute(
        sa.select(db.observation.c.evaluation_status, db.observation.c.margin_certificate_public_id)
    ).one() == ("error", None)
    assert db.connection.scalar(sa.select(db.state.c.error)) == "legacy placeholder"


@pytest.mark.parametrize("table", ["observation", "state"])
def test_verdict_downgrade_refuses_incompatible_history_before_ddl(
    verdict_database: _VerdictDatabase, table: str
) -> None:
    """Downgrade cannot erase newer completed or weak margin semantics.

    Given: An observation with a certificate or a state retaining certified evidence.
    When: The downgrade is invoked.
    Then: It refuses before altering either table.
    """
    db = verdict_database
    if table == "observation":
        db.connection.execute(db.observation.insert(), _observation("matched"))
    else:
        db.connection.execute(db.state.insert(), _state("error", "matched"))
    with (
        Operations.context(MigrationContext.configure(db.connection)),
        pytest.raises(RuntimeError, match="downgrade refused"),
    ):
        downgrade_margin_cash_verdict_schema()
    keys = sa.inspect(db.connection).get_foreign_keys(db.observation.name)
    assert [key["name"] for key in keys] == [MARGIN_CASH_OBSERVATION_CERTIFICATE_FK]


def test_verdict_postgres_upgrade_renders_native_fk_and_requires_online_downgrade() -> None:
    """Compile the PostgreSQL DDL and protect history when an online check is impossible.

    Given: An offline PostgreSQL Alembic context.
    When: Upgrade and downgrade statements are requested.
    Then: Upgrade includes the native UUID linkage and downgrade requires an online check.
    """
    sql = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": sql}
    )
    with Operations.context(context):
        upgrade_margin_cash_verdict_schema()
        with pytest.raises(RuntimeError, match="online history check"):
            downgrade_margin_cash_verdict_schema()
    assert "ADD COLUMN margin_certificate_public_id UUID" in sql.getvalue()
    assert "FOREIGN KEY(margin_certificate_public_id)" in sql.getvalue()


def _evaluation(status: str) -> PortfolioReconciliationEvaluationRow:
    """Build a classified margin evaluation without comparison evidence."""
    return {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "evaluation_status": status,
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
        "error": None,
        "session_id": _SESSION,
        "sequence_id": 1,
        "bus_time": _NOW,
    }


@pytest.mark.parametrize("status", ["incomplete", "unsupported", "error"])
def test_weak_margin_evaluation_requires_reason_and_never_admits_fresh_evidence(
    status: str,
) -> None:
    """Run the same weak margin rules before the repository writes anything.

    Given: One classified live margin scope.
    When: A weak outcome is presented with a missing reason or a fabricated chain tip.
    Then: Each forgery is rejected and an evidence-free result with a reason is accepted.
    """
    evaluation = _evaluation(status)
    with pytest.raises(RuntimeError, match="non-empty reason"):
        validate_portfolio_reconciliation_evaluation_config(evaluation, _CONFIG)
    evaluation["error"] = "terminal cash cut unavailable"
    validate_portfolio_reconciliation_evaluation_config(evaluation, _CONFIG)
    evaluation["source_chain_tip"] = "a" * 64
    with pytest.raises(RuntimeError, match="cannot carry full evidence"):
        validate_portfolio_reconciliation_evaluation_config(evaluation, _CONFIG)


def test_full_margin_evaluation_requires_closed_certificate_shape_before_lineage() -> None:
    """Separate complete margin evaluations from unauthorized certificate claims.

    Given: A full margin evaluation with a zero execution watermark.
    When: It has complete fields, loses evidence, or is relabeled as another method.
    Then: Only the complete margin evaluation passes shape validation.
    """
    evaluation = _evaluation("matched")
    evaluation["venue_account_state_public_id"] = _ACCOUNT_STATE
    evaluation["venue_account_observation_id"] = 88
    evaluation["account_authoritative_until"] = _UNTIL
    evaluation["source_watermark_kind"] = "scope_sequence"
    evaluation["source_watermark"] = 0
    evaluation["source_chain_tip"] = "a" * 64
    evaluation["margin_certificate_public_id"] = _CERTIFICATE
    evaluation["anchor_public_id"] = _ANCHOR
    evaluation["expected_json"] = "{}"
    evaluation["actual_json"] = "{}"
    evaluation["difference_json"] = "{}"
    evaluation["tolerance_json"] = "{}"
    validate_portfolio_reconciliation_evaluation_config(evaluation, _CONFIG)
    evaluation["actual_json"] = None
    with pytest.raises(RuntimeError, match="requires its certificate and evidence"):
        validate_portfolio_reconciliation_evaluation_config(evaluation, _CONFIG)
    evaluation["method"] = "spot_execution_replay"
    with pytest.raises(RuntimeError, match="cannot carry a margin cash certificate"):
        validate_portfolio_reconciliation_evaluation_config(evaluation, _CONFIG)


def test_margin_evaluation_and_lineage_reject_invalid_status_and_certificate_mismatch() -> None:
    """Reject unknown margin statuses and retained observations with broken certificate linkage.

    Given: A live ``margin_ledger_replay`` configuration and a retained state
        referencing one prior ``matched`` observation and one current ``error``
        observation,
    When: An evaluation carries an unknown status, or the retained observations
        either match certificate shape, omit the full observation's certificate,
        or attach a certificate to the weak observation,
    Then: Unknown status raises ``status is incompatible with method``, valid
        retained margin lineage passes, and either certificate mismatch raises
        ``margin reconciliation state references an invalid certificate``.
    """
    invalid_status = _evaluation("pending")
    invalid_status["error"] = "unexpected status"
    with pytest.raises(RuntimeError, match="status is incompatible with method"):
        validate_portfolio_reconciliation_evaluation_config(invalid_status, _CONFIG)

    state: PortfolioReconciliationStateRow = {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "current_evaluation_status": "error",
        "current_observation_id": 2,
        "last_full_observation_id": 1,
        "last_full_outcome": "matched",
        "detail_source_observation_id": 1,
        "consecutive_full_mismatches": 0,
        "open_drift_episode_public_id": None,
        "venue_account_state_public_id": _ACCOUNT_STATE,
        "venue_account_observation_id": 88,
        "source_watermark_kind": "scope_sequence",
        "source_watermark": 0,
        "source_chain_tip": "a" * 64,
        "anchor_public_id": _ANCHOR,
        "expected_json": "{}",
        "actual_json": "{}",
        "difference_json": "{}",
        "tolerance_json": "{}",
        "reconciled_at": _NOW,
        "authoritative_until": _UNTIL,
        "error": "terminal cash cut unavailable",
        "public_id": str(UUID(int=9)),
        "timestamp": _NOW,
        "session_id": _SESSION,
        "sequence_id": 2,
    }
    full_obs: PortfolioReconciliationLineageObservationRow = {
        "id": 1,
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "evaluation_status": "matched",
        "resulting_full_mismatch_count": 0,
        "drift_episode_public_id": None,
        "venue_account_state_public_id": _ACCOUNT_STATE,
        "venue_account_observation_id": 88,
        "account_authoritative_until": _UNTIL,
        "source_watermark_kind": "scope_sequence",
        "source_watermark": 0,
        "source_chain_tip": "a" * 64,
        "anchor_public_id": _ANCHOR,
        "margin_certificate_public_id": _CERTIFICATE,
        "expected_json": "{}",
        "actual_json": "{}",
        "difference_json": "{}",
        "tolerance_json": "{}",
        "error": None,
        "timestamp": _NOW,
        "session_id": _SESSION,
        "sequence_id": 1,
    }
    weak_obs: PortfolioReconciliationLineageObservationRow = {
        "id": 2,
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "evaluation_status": "error",
        "resulting_full_mismatch_count": 0,
        "drift_episode_public_id": None,
        "venue_account_state_public_id": None,
        "venue_account_observation_id": None,
        "account_authoritative_until": None,
        "source_watermark_kind": None,
        "source_watermark": None,
        "source_chain_tip": None,
        "anchor_public_id": None,
        "margin_certificate_public_id": None,
        "expected_json": None,
        "actual_json": None,
        "difference_json": None,
        "tolerance_json": None,
        "error": "terminal cash cut unavailable",
        "timestamp": _NOW,
        "session_id": _SESSION,
        "sequence_id": 2,
    }
    validate_portfolio_reconciliation_observation_lineage(state, [full_obs, weak_obs])

    missing_cert_full: PortfolioReconciliationLineageObservationRow = {
        **full_obs,
        "margin_certificate_public_id": None,
    }
    with pytest.raises(RuntimeError, match="references an invalid certificate"):
        validate_portfolio_reconciliation_observation_lineage(state, [missing_cert_full, weak_obs])

    forged_cert_weak: PortfolioReconciliationLineageObservationRow = {
        **weak_obs,
        "margin_certificate_public_id": _CERTIFICATE,
    }
    with pytest.raises(RuntimeError, match="references an invalid certificate"):
        validate_portfolio_reconciliation_observation_lineage(state, [full_obs, forged_cert_weak])
