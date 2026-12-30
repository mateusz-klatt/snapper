"""Bind a Kraken cash reconciliation verdict to immutable cut certificates."""

import re
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import NotRequired
from typing import TypedDict
from typing import Unpack

from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.application.portfolio.execution_chain import execution_chain_genesis
from snapper.application.portfolio.reconciliation_invariants import (
    portfolio_reconciliation_evaluation_has_no_nonfull_evidence,
)
from snapper.data.margin_cash_lineage_types import MarginCashCertificateLineage
from snapper.data.margin_cash_lineage_types import MarginCashCredentialRevision
from snapper.data.margin_cash_lineage_types import MarginCashCutLineage
from snapper.data.margin_cash_lineage_types import MarginCashOpeningPromotion
from snapper.data.margin_cash_lineage_types import MarginCashTerminalReceipt
from snapper.data.repository_types import MarginCashCertificateRow
from snapper.data.repository_types import MarginCashCutRow
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow

__all__ = [
    "MarginCashCertificateLineage",
    "MarginCashCredentialRevision",
    "MarginCashCutLineage",
    "MarginCashTerminalReceipt",
    "margin_cash_certificate_lineage",
    "validate_margin_cash_lineage",
]

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)
_CHAIN_TIP = re.compile(r"[0-9a-f]{64}")
_CUTOFF_TEXT = re.compile(r"[0-9]+(?:\.[0-9]+)?")


class _CertificateSources(TypedDict):
    """Keep the stored terminal receipts and any proven change of opening role together."""

    opening_receipt: MarginCashTerminalReceipt
    closing_receipt: MarginCashTerminalReceipt
    opening_promotion: NotRequired[MarginCashOpeningPromotion | None]


def _cut_lineage(row: MarginCashCutRow, receipt: MarginCashTerminalReceipt) -> MarginCashCutLineage:
    """Recover a cut and its receipt without rounding the stored cutoff."""
    cutoff_text = row["cutoff_text"]
    if len(cutoff_text) > 64 or not _CUTOFF_TEXT.fullmatch(cutoff_text):
        raise RuntimeError("stored margin cash cutoff is not a decimal")
    return MarginCashCutLineage(
        public_id=row["public_id"],
        wallet_public_id=row["wallet_public_id"],
        account_scope=row["account_scope"],
        opening_generation_public_id=row["opening_generation_public_id"],
        method_config_revision_id=row["method_config_revision_id"],
        credential=MarginCashCredentialRevision(
            row["credential_public_id"],
            row["wallet_public_id"],
            row["exchange"],
            "api_key_secret",
            row["credential_timestamp"],
        ),
        venue_account_state_public_id=row["venue_account_state_public_id"],
        venue_account_observation_id=row["venue_account_observation_id"],
        terminal_receipt_id=row["terminal_receipt_id"],
        terminal_receipt=receipt,
        cutoff=Decimal(cutoff_text),
        source_watermark=row["source_watermark"],
        source_chain_tip=row["source_chain_tip"],
    )


def margin_cash_certificate_lineage(
    certificate: MarginCashCertificateRow,
    opening: MarginCashCutRow,
    closing: MarginCashCutRow,
    **sources: Unpack[_CertificateSources],
) -> MarginCashCertificateLineage:
    """Resolve a persisted certificate against its two named cuts and active-method scope.

    Args:
        certificate: Immutable certificate as loaded from storage.
        opening: Certified cut referenced as this certificate's opening point.
        closing: Certified cut referenced as this certificate's closing point.
        **sources: Both persisted terminal receipts and the matched promotion for a reused cut.

    Returns:
        The stored provenance for use by the writer or read-side validator.

    Raises:
        RuntimeError: When the row links, cut roles or exact cutoff are invalid.
    """
    config_id = certificate["method_config_public_id"]
    if (opening["public_id"], closing["public_id"]) != (
        certificate["opening_cut_public_id"],
        certificate["closing_cut_public_id"],
    ):
        raise RuntimeError("stored margin cash certificate points to different cuts")
    if (opening["method_config_public_id"], closing["method_config_public_id"]) != (
        config_id,
        config_id,
    ):
        raise RuntimeError("stored margin cash cuts belong to a different configuration")
    promotion = sources.get("opening_promotion")
    if closing["is_opening"] is not False or not _has_opening_role(opening, promotion):
        raise RuntimeError("stored margin cash certificate has invalid cut roles")
    if opening["mode"] != "live" or closing["mode"] != "live":
        raise RuntimeError("stored margin cash cuts must be live")
    return MarginCashCertificateLineage(
        public_id=certificate["public_id"],
        method_config_public_id=config_id,
        opening=_cut_lineage(opening, sources["opening_receipt"]),
        closing=_cut_lineage(closing, sources["closing_receipt"]),
        native_manifest_ref=certificate["native_manifest_ref"],
        evaluation_status=certificate["evaluation_status"],
        authoritative_until=certificate["authoritative_until"],
        opening_promotion=promotion,
    )


def _has_opening_role(
    opening: MarginCashCutRow, promotion: MarginCashOpeningPromotion | None
) -> bool:
    """Preserve the immutable cut role and require provenance when a closing becomes an anchor."""
    if opening["is_opening"] is True:
        return promotion is None
    return (
        opening["is_opening"] is False
        and promotion is not None
        and (promotion.opening_cut_public_id, promotion.previous_opening_cut_public_id)
        == (opening["public_id"], opening["opening_generation_public_id"])
    )


def _epoch_seconds(value: datetime) -> Decimal:
    """Convert an aware clock to exact Unix seconds without using floats."""
    microseconds = (value - _EPOCH) // _MICROSECOND
    seconds, fraction = divmod(abs(microseconds), 1_000_000)
    sign = "-" if microseconds < 0 else ""
    return Decimal(f"{sign}{seconds}.{fraction:06d}")


def _validate_cut(cut: MarginCashCutLineage, wallet_public_id: str) -> None:
    """Reject an incomplete or foreign cut before checking the pair."""
    if not all(
        value and value == value.strip()
        for value in (
            cut.public_id,
            cut.wallet_public_id,
            cut.account_scope,
            cut.opening_generation_public_id,
            cut.credential.public_id,
            cut.venue_account_state_public_id,
            cut.terminal_receipt_id,
        )
    ):
        raise RuntimeError("margin cash cut is missing source identity")
    if type(cut.method_config_revision_id) is not int or cut.method_config_revision_id <= 0:
        raise RuntimeError("margin cash cut has an invalid method revision")
    credential = cut.credential
    if (cut.wallet_public_id, credential.wallet_public_id, credential.exchange) != (
        wallet_public_id,
        wallet_public_id,
        "kraken",
    ) or credential.credential_type != "api_key_secret":
        raise RuntimeError("margin cash cut belongs to a foreign credential or wallet")
    if (
        credential.timestamp.utcoffset() is None
        or not cut.cutoff.is_finite()
        or cut.cutoff < 0
        or cut.cutoff < _epoch_seconds(credential.timestamp)
    ):
        raise RuntimeError("margin cash cut has an invalid cutoff or credential clock")
    if type(cut.venue_account_observation_id) is not int or cut.venue_account_observation_id <= 0:
        raise RuntimeError("margin cash cut has an invalid account attempt")
    _validate_cut_execution_prefix(cut)
    _validate_terminal_receipt(cut)


def _validate_cut_execution_prefix(cut: MarginCashCutLineage) -> None:
    """Verify the watermark and prefix tip against the cut's wallet scope."""
    if type(cut.source_watermark) is not int or cut.source_watermark < 0:
        raise RuntimeError("margin cash cut has an invalid execution watermark")
    if not _CHAIN_TIP.fullmatch(cut.source_chain_tip):
        raise RuntimeError("margin cash cut has an invalid execution chain tip")
    try:
        genesis = execution_chain_genesis(cut.wallet_public_id, "kraken", "live")
    except ExecutionChainError as exc:
        raise RuntimeError("margin cash cut cannot identify the local chain") from exc
    if cut.source_watermark == 0 and cut.source_chain_tip != genesis:
        raise RuntimeError("margin cash cut has the wrong empty-chain tip")
    if cut.source_watermark > 0 and cut.source_chain_tip == genesis:
        raise RuntimeError("margin cash cut uses the empty-chain tip after executions")


def _validate_terminal_receipt(cut: MarginCashCutLineage) -> None:
    """Check receipt identity, settled status and exact window against the cut."""
    receipt = cut.terminal_receipt
    if (
        receipt.observation_id,
        receipt.wallet_public_id,
        receipt.exchange,
        receipt.mode,
    ) != (cut.terminal_receipt_id, cut.wallet_public_id, "kraken", "live"):
        raise RuntimeError("margin cash cut has a foreign terminal receipt")
    if receipt.evidence_status is not None:
        raise RuntimeError("margin cash cut has an incomplete terminal receipt")
    if (
        type(receipt.window_start) is not int
        or type(receipt.window_end) is not int
        or not 0 <= receipt.window_start < cut.cutoff <= receipt.window_end
    ):
        raise RuntimeError("margin cash terminal receipt does not cover the cut")


def _validate_cut_order(certificate: MarginCashCertificateLineage) -> None:
    """Require two distinct, ordered cuts from the same credential and account."""
    opening, closing = certificate.opening, certificate.closing
    promotion = certificate.opening_promotion
    if promotion is None:
        generation = opening.opening_generation_public_id
    else:
        if (
            promotion.opening_cut_public_id != opening.public_id
            or promotion.previous_opening_cut_public_id != opening.opening_generation_public_id
            or promotion.previous_opening_cut_public_id == opening.public_id
            or not promotion.source_certificate_public_id
            or promotion.source_certificate_public_id == certificate.public_id
        ):
            raise RuntimeError("margin cash opening promotion does not match certified lineage")
        generation = opening.public_id
    if (generation, opening.method_config_revision_id) != (
        closing.opening_generation_public_id,
        closing.method_config_revision_id,
    ):
        raise RuntimeError("margin cash cuts disagree on opening generation or method revision")
    if (opening.account_scope, opening.credential) != (closing.account_scope, closing.credential):
        raise RuntimeError("margin cash cuts disagree on account scope or credential revision")
    if (
        opening.public_id == closing.public_id
        or opening.venue_account_observation_id >= closing.venue_account_observation_id
        or opening.cutoff >= closing.cutoff
    ):
        raise RuntimeError("margin cash verdict requires distinct ordered cuts")
    if opening.source_watermark > closing.source_watermark:
        raise RuntimeError("margin cash verdict reverses the local execution prefix")
    if (opening.source_watermark == closing.source_watermark) != (
        opening.source_chain_tip == closing.source_chain_tip
    ):
        raise RuntimeError("margin cash cuts disagree on local execution prefix progression")


def _validate_closing_evidence(
    evaluation: PortfolioReconciliationEvaluationRow, certificate: MarginCashCertificateLineage
) -> None:
    """Require exact closing provenance and bound the authority granted by the verdict."""
    closing = certificate.closing
    actual = (
        evaluation["anchor_public_id"],
        evaluation["venue_account_state_public_id"],
        evaluation["venue_account_observation_id"],
        evaluation["source_watermark_kind"],
        evaluation["source_watermark"],
        evaluation.get("source_chain_tip"),
    )
    expected = (
        certificate.opening.public_id,
        closing.venue_account_state_public_id,
        closing.venue_account_observation_id,
        "scope_sequence",
        closing.source_watermark,
        closing.source_chain_tip,
    )
    if (
        actual != expected
        or type(evaluation["venue_account_observation_id"]) is not int
        or type(evaluation["source_watermark"]) is not int
    ):
        raise RuntimeError("margin cash evaluation does not match certified cut lineage")
    evaluation_time = evaluation["bus_time"]
    deadline = evaluation["account_authoritative_until"]
    if deadline is None or any(
        clock.utcoffset() is None
        for clock in (evaluation_time, deadline, certificate.authoritative_until)
    ):
        raise RuntimeError("margin cash verdict has no valid authority deadline")
    if closing.cutoff > _epoch_seconds(evaluation_time) or not (
        evaluation_time <= deadline <= certificate.authoritative_until
    ):
        raise RuntimeError("margin cash verdict exceeds its certified authority window")


def validate_margin_cash_lineage(
    evaluation: PortfolioReconciliationEvaluationRow,
    certificate: MarginCashCertificateLineage | None,
    *,
    active_config_public_id: str | None,
    active_config_revision_id: int | None,
) -> None:
    """Verify that one margin verdict names its exact certified authority.

    This validator sees resolved immutable proof, not ledger rows or account
    reads. Its deadline check applies at evaluation time. Callers must also
    consult active credential, source revocations and freshness when writing
    or granting current authority.

    Args:
        evaluation: Verdict whose provenance will be persisted or read.
        certificate: Resolved certificate referenced by the verdict, if any.
        active_config_public_id: Stable ID of the current reconciliation configuration.
        active_config_revision_id: Physical ID of its exact current revision.

    Raises:
        RuntimeError: Proof is missing, foreign, inconsistent or out of time.
    """
    certificate_public_id = evaluation.get("margin_certificate_public_id")
    if evaluation["method"] != "margin_ledger_replay":
        if certificate_public_id is not None or certificate is not None:
            raise RuntimeError("non-margin verdict cannot carry a margin cash certificate")
        return
    if evaluation["evaluation_status"] not in ("matched", "mismatched"):
        if (
            certificate_public_id is not None
            or certificate is not None
            or evaluation.get("source_chain_tip") is not None
            or not portfolio_reconciliation_evaluation_has_no_nonfull_evidence(evaluation)
        ):
            raise RuntimeError("non-full margin verdict cannot carry full evidence")
        return
    if (
        certificate is None
        or not certificate_public_id
        or certificate.public_id != certificate_public_id
        or not active_config_public_id
        or certificate.method_config_public_id != active_config_public_id
        or type(active_config_revision_id) is not int
        or certificate.opening.method_config_revision_id != active_config_revision_id
    ):
        raise RuntimeError("full margin verdict requires its exact certificate and configuration")
    if evaluation["evaluation_status"] != certificate.evaluation_status:
        raise RuntimeError("margin cash verdict differs from its certified outcome")
    if (evaluation["exchange"], evaluation["mode"]) != ("kraken", "live"):
        raise RuntimeError("margin cash verdict requires a live Kraken account")
    manifest = certificate.native_manifest_ref
    if not manifest or manifest != manifest.strip():
        raise RuntimeError("margin cash verdict requires its native manifest")
    _validate_cut(certificate.opening, evaluation["wallet_public_id"])
    _validate_cut(certificate.closing, evaluation["wallet_public_id"])
    _validate_cut_order(certificate)
    _validate_closing_evidence(evaluation, certificate)
