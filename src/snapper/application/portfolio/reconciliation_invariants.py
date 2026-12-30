"""Pure invariant validation for durable portfolio reconciliation truth."""

from typing import Final

from snapper.application.portfolio.reconciliation_methods import RealPortfolioReconciliationMethod
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.repository_types import PortfolioReconciliationLineageObservationRow
from snapper.data.repository_types import PortfolioReconciliationMethodConfigRow
from snapper.data.repository_types import PortfolioReconciliationStateRow
from snapper.data.repository_types import SpotReconciliationAnchorRow

_REAL_PORTFOLIO_RECONCILIATION_METHODS: Final[tuple[RealPortfolioReconciliationMethod, ...]] = (
    "futures_position",
    "spot_execution_replay",
    "margin_ledger_replay",
)
_FULL_EVALUATION_STATUSES = ("matched", "mismatched")
_WEAK_EVALUATION_STATUSES = ("incomplete", "unsupported", "error")


def portfolio_reconciliation_evaluation_has_no_nonfull_evidence(
    evaluation: PortfolioReconciliationEvaluationRow,
) -> bool:
    """Return whether a non-full-only method carries no forbidden evidence.

    Args:
        evaluation: Raw reconciliation evaluation to inspect.

    Returns:
        Whether every full-evidence field is absent.
    """
    return all(
        evaluation[field] is None
        for field in (
            "venue_account_state_public_id",
            "venue_account_observation_id",
            "account_authoritative_until",
            "source_watermark_kind",
            "source_watermark",
            "anchor_public_id",
            "expected_json",
            "actual_json",
            "difference_json",
            "tolerance_json",
        )
    )


def _state_has_no_retained_evidence(
    state: PortfolioReconciliationStateRow,
) -> bool:
    """Return whether no full result or derived evidence is retained."""
    return (
        state["last_full_observation_id"] is None
        and state["last_full_outcome"] is None
        and state["detail_source_observation_id"] is None
        and state["consecutive_full_mismatches"] == 0
        and state["open_drift_episode_public_id"] is None
        and state["anchor_public_id"] is None
        and state["venue_account_state_public_id"] is None
        and state["venue_account_observation_id"] is None
        and state["source_watermark_kind"] is None
        and state["source_watermark"] is None
        and state["expected_json"] is None
        and state["actual_json"] is None
        and state["difference_json"] is None
        and state["tolerance_json"] is None
        and state["reconciled_at"] is None
        and state["authoritative_until"] is None
    )


def unclassified_state_has_no_retained_evidence(
    state: PortfolioReconciliationStateRow,
) -> bool:
    """Return whether an unclassified state can transition to its first config.

    Args:
        state: Reconciliation state to inspect.

    Returns:
        Whether the state is unclassified, non-full, and evidence-free.
    """
    return (
        state["method"] == "unclassified"
        and state["current_evaluation_status"] in ("incomplete", "error")
        and _state_has_no_retained_evidence(state)
    )


def _validate_margin_evaluation(evaluation: PortfolioReconciliationEvaluationRow) -> None:
    """Require full certificate shape or an evidence-free weak margin evaluation."""
    status = evaluation["evaluation_status"]
    certificate = evaluation.get("margin_certificate_public_id")
    chain_tip = evaluation.get("source_chain_tip")
    if status in _FULL_EVALUATION_STATUSES:
        if (
            evaluation["exchange"] != "kraken"
            or not certificate
            or not evaluation["anchor_public_id"]
            or evaluation["source_watermark_kind"] != "scope_sequence"
            or not chain_tip
            or any(
                evaluation[field] is None
                for field in (
                    "venue_account_state_public_id",
                    "venue_account_observation_id",
                    "account_authoritative_until",
                    "source_watermark",
                    "expected_json",
                    "actual_json",
                    "difference_json",
                    "tolerance_json",
                )
            )
        ):
            raise RuntimeError("full margin reconciliation requires its certificate and evidence")
        return
    if status not in _WEAK_EVALUATION_STATUSES:
        raise RuntimeError("portfolio reconciliation status is incompatible with method")
    if (
        certificate is not None
        or chain_tip is not None
        or not portfolio_reconciliation_evaluation_has_no_nonfull_evidence(evaluation)
    ):
        raise RuntimeError("non-full margin reconciliation cannot carry full evidence")
    if not (evaluation["error"] or "").strip():
        raise RuntimeError("non-full margin reconciliation requires a non-empty reason")


def _margin_state_has_valid_retention(state: PortfolioReconciliationStateRow) -> bool:
    """Check that margin state either retains a certified boundary or no evidence."""
    if state["last_full_outcome"] is None:
        return (
            state["current_evaluation_status"] in _WEAK_EVALUATION_STATUSES
            and _state_has_no_retained_evidence(state)
            and state.get("source_chain_tip") is None
        )
    return (
        state["exchange"] == "kraken"
        and bool(state["anchor_public_id"])
        and state["source_watermark_kind"] == "scope_sequence"
        and bool(state.get("source_chain_tip"))
    )


def _validate_evaluation_method_status(
    evaluation: PortfolioReconciliationEvaluationRow,
    method: str,
    status: str,
) -> None:
    """Validate method-specific status and evidence constraints."""
    if method == "margin_ledger_replay":
        _validate_margin_evaluation(evaluation)
        return
    if evaluation.get("margin_certificate_public_id") is not None:
        raise RuntimeError("non-margin reconciliation cannot carry a margin cash certificate")
    if method in ("futures_position", "spot_execution_replay"):
        if status not in _FULL_EVALUATION_STATUSES + _WEAK_EVALUATION_STATUSES:
            raise RuntimeError("portfolio reconciliation status is incompatible with method")
        return
    if method == "unclassified":
        if status not in ("incomplete", "error"):
            raise RuntimeError("unclassified reconciliation status is invalid")
        if not portfolio_reconciliation_evaluation_has_no_nonfull_evidence(evaluation):
            raise RuntimeError("unclassified reconciliation cannot carry full evidence")
        return
    raise RuntimeError("portfolio reconciliation method is invalid")


def _validate_evaluation_config(
    method: str,
    config: PortfolioReconciliationMethodConfigRow | None,
) -> None:
    """Validate active method configuration against an evaluation method."""
    if method == "unclassified":
        if config is not None:
            raise RuntimeError("unclassified reconciliation conflicts with active config")
        return
    if config is None or config["method"] != method:
        raise RuntimeError("reconciliation evaluation conflicts with active method config")


def validate_portfolio_reconciliation_evaluation_config(
    evaluation: PortfolioReconciliationEvaluationRow,
    config: PortfolioReconciliationMethodConfigRow | None,
) -> None:
    """Fail closed on invalid status, config mismatch, or non-full evidence.

    Args:
        evaluation: Raw reconciliation evaluation to validate.
        config: Active durable method config, if one exists.

    Returns:
        None.

    Raises:
        RuntimeError: If identity, method, status, evidence, error detail, or
            active config is inconsistent.
    """
    method = evaluation["method"]
    status = evaluation["evaluation_status"]
    exchange = evaluation["exchange"]
    if evaluation["mode"] != "live" or not exchange or exchange.strip().lower() != exchange:
        raise RuntimeError("portfolio reconciliation identity is invalid")
    _validate_evaluation_method_status(evaluation, method, status)
    if status == "error" and not (evaluation["error"] or "").strip():
        raise RuntimeError("error reconciliation requires a non-empty reason")
    _validate_evaluation_config(method, config)


def validate_portfolio_reconciliation_method_transition(
    existing: PortfolioReconciliationStateRow | None,
    evaluation: PortfolioReconciliationEvaluationRow,
    config: PortfolioReconciliationMethodConfigRow | None,
) -> None:
    """Permit only a safe unclassified-to-first-real-method transition.

    Args:
        existing: Active predecessor state, if one exists.
        evaluation: Incoming raw reconciliation evaluation.
        config: Active durable method config, if one exists.

    Returns:
        None.

    Raises:
        RuntimeError: If retained evidence or the method transition is invalid.
    """
    if existing is None:
        return
    incoming_method = evaluation["method"]
    if existing["method"] == incoming_method:
        if existing["method"] == "unclassified" and not (
            unclassified_state_has_no_retained_evidence(existing)
        ):
            raise RuntimeError("unclassified reconciliation state retains forbidden evidence")
        if existing["method"] == "margin_ledger_replay" and not (
            _margin_state_has_valid_retention(existing)
        ):
            raise RuntimeError("margin ledger reconciliation state retains forbidden evidence")
        return
    if (
        existing["method"] == "unclassified"
        and incoming_method in _REAL_PORTFOLIO_RECONCILIATION_METHODS
        and config is not None
        and config["method"] == incoming_method
        and unclassified_state_has_no_retained_evidence(existing)
    ):
        return
    raise RuntimeError("portfolio reconciliation method transition is invalid")


def _validate_margin_observation_certificates(
    observations: list[PortfolioReconciliationLineageObservationRow],
) -> None:
    """Ensure every retained margin reference has the certificate shape of its result."""
    for observation in observations:
        full = observation["evaluation_status"] in _FULL_EVALUATION_STATUSES
        certificate = observation.get("margin_certificate_public_id")
        valid_certificate = bool(certificate) if full else certificate is None
        if observation["method"] != "margin_ledger_replay" or not valid_certificate:
            raise RuntimeError("margin reconciliation state references an invalid certificate")


def validate_portfolio_reconciliation_observation_lineage(
    existing: PortfolioReconciliationStateRow,
    observations: list[PortfolioReconciliationLineageObservationRow],
) -> None:
    """Validate predecessor observation references, identity, and metadata.

    Args:
        existing: Active predecessor reconciliation state.
        observations: Observations loaded for every reference retained by the state.

    Returns:
        None.

    Raises:
        RuntimeError: If any referenced observation is missing, foreign, or
            inconsistent with retained state metadata.
    """
    observation_ids = {
        observation_id
        for observation_id in (
            existing["current_observation_id"],
            existing["last_full_observation_id"],
            existing["detail_source_observation_id"],
        )
        if observation_id is not None
    }
    observations_by_id = {observation["id"]: observation for observation in observations}
    if set(observations_by_id) != observation_ids:
        raise RuntimeError("reconciliation state references a missing observation")
    if existing["method"] == "margin_ledger_replay":
        _validate_margin_observation_certificates(observations)
    for observation in observations:
        if (
            observation["wallet_public_id"] != existing["wallet_public_id"]
            or observation["exchange"] != existing["exchange"]
            or observation["mode"] != existing["mode"]
        ):
            raise RuntimeError("reconciliation state references a foreign observation")
    current = observations_by_id[existing["current_observation_id"]]
    if (
        current["method"] != existing["method"]
        or current["evaluation_status"] != existing["current_evaluation_status"]
        or current["resulting_full_mismatch_count"] != existing["consecutive_full_mismatches"]
        or current["drift_episode_public_id"] != existing["open_drift_episode_public_id"]
        or current["error"] != existing["error"]
        or current["session_id"] != existing["session_id"]
        or current["sequence_id"] != existing["sequence_id"]
    ):
        raise RuntimeError("reconciliation state current observation metadata is inconsistent")
    if existing["last_full_observation_id"] is not None:
        last_full = observations_by_id[existing["last_full_observation_id"]]
        if (
            last_full["evaluation_status"] != existing["last_full_outcome"]
            or last_full["resulting_full_mismatch_count"] != existing["consecutive_full_mismatches"]
            or last_full["drift_episode_public_id"] != existing["open_drift_episode_public_id"]
        ):
            raise RuntimeError("reconciliation state last-full observation is inconsistent")
    if existing["detail_source_observation_id"] is not None:
        detail = observations_by_id[existing["detail_source_observation_id"]]
        if (
            detail["resulting_full_mismatch_count"] != existing["consecutive_full_mismatches"]
            or detail["drift_episode_public_id"] != existing["open_drift_episode_public_id"]
            or detail["venue_account_state_public_id"] != existing["venue_account_state_public_id"]
            or detail["venue_account_observation_id"] != existing["venue_account_observation_id"]
            or detail["source_watermark_kind"] != existing["source_watermark_kind"]
            or detail["source_watermark"] != existing["source_watermark"]
            or detail["anchor_public_id"] != existing["anchor_public_id"]
            or detail["expected_json"] != existing["expected_json"]
            or detail["actual_json"] != existing["actual_json"]
            or detail["difference_json"] != existing["difference_json"]
            or detail["tolerance_json"] != existing["tolerance_json"]
            or detail["timestamp"] != existing["reconciled_at"]
            or detail["account_authoritative_until"] != existing["authoritative_until"]
            or (
                existing["method"] == "margin_ledger_replay"
                and detail.get("source_chain_tip") != existing.get("source_chain_tip")
            )
        ):
            raise RuntimeError("reconciliation state detail observation is inconsistent")


def validate_portfolio_reconciliation_latest_observation_lineage(
    existing: PortfolioReconciliationStateRow,
    latest_ordered_observation_id: int | None,
    latest_appended_observation_id: int | None,
) -> None:
    """Validate that predecessor state references both notions of latest evidence.

    Args:
        existing: Active predecessor reconciliation state.
        latest_ordered_observation_id: Latest identity by evaluation ordering.
        latest_appended_observation_id: Latest identity by append ordering.

    Returns:
        None.

    Raises:
        RuntimeError: If the active state does not reference both latest identities.
    """
    if (
        existing["current_observation_id"] != latest_ordered_observation_id
        or existing["current_observation_id"] != latest_appended_observation_id
    ):
        raise RuntimeError("reconciliation state does not reference the latest observation")


def validate_portfolio_reconciliation_spot_anchor_lineage(
    evaluation: PortfolioReconciliationEvaluationRow,
    anchor: SpotReconciliationAnchorRow | None,
) -> None:
    """Validate the certified anchor boundary for one full spot result.

    Args:
        evaluation: Full evaluation whose anchor lineage must be certified.
        anchor: Active durable anchor referenced by the evaluation, if found.

    Returns:
        None.

    Raises:
        RuntimeError: If required anchor lineage is absent, foreign, or ahead
            of the evaluation boundary.
    """
    if evaluation["method"] != "spot_execution_replay" or evaluation["evaluation_status"] not in (
        "matched",
        "mismatched",
    ):
        return
    anchor_public_id = evaluation["anchor_public_id"]
    source_watermark = evaluation["source_watermark"]
    if anchor_public_id is None or source_watermark is None:
        raise RuntimeError("full spot reconciliation requires anchor lineage")
    if evaluation["source_watermark_kind"] != "scope_sequence":
        raise RuntimeError("full spot reconciliation requires scope-sequence lineage")
    if (
        anchor is None
        or anchor["public_id"] != anchor_public_id
        or anchor["wallet_public_id"] != evaluation["wallet_public_id"]
        or anchor["exchange"] != evaluation["exchange"]
        or anchor["mode"] != evaluation["mode"]
        or anchor["source_watermark_kind"] != "scope_sequence"
        or anchor["source_watermark"] > source_watermark
    ):
        raise RuntimeError("spot reconciliation anchor lineage is invalid")
