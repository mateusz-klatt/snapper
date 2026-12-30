"""Synthetic coverage of the exact source links for Kraken cash verdicts."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import uuid7

import pytest

from snapper.application.portfolio.execution_chain import execution_chain_genesis
from snapper.application.portfolio.margin_cash_lineage import MarginCashCertificateLineage
from snapper.application.portfolio.margin_cash_lineage import MarginCashCredentialRevision
from snapper.application.portfolio.margin_cash_lineage import MarginCashCutLineage
from snapper.application.portfolio.margin_cash_lineage import MarginCashTerminalReceipt
from snapper.application.portfolio.margin_cash_lineage import margin_cash_certificate_lineage
from snapper.application.portfolio.margin_cash_lineage import validate_margin_cash_lineage
from snapper.data.margin_cash_lineage_types import MarginCashOpeningPromotion
from snapper.data.margin_cash_opening_store import MarginCashOpeningScope
from snapper.data.margin_cash_opening_store import MarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import margin_cash_read_retains_opening
from snapper.data.repository_types import MarginCashCertificateRow
from snapper.data.repository_types import MarginCashCutRow
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow

_WALLET = "0eeab5fb-5fd1-4a46-85e9-d0294dc313a5"
_OPENING_RECEIPT = MarginCashTerminalReceipt(
    "opening-receipt", _WALLET, "kraken", "live", 80, 110, None
)
_CLOSING_RECEIPT = replace(
    _OPENING_RECEIPT, observation_id="closing-receipt", window_start=110, window_end=122
)
_OPENING = MarginCashCutLineage(
    public_id="opening",
    wallet_public_id=_WALLET,
    account_scope="spot-account",
    opening_generation_public_id="opening-generation",
    method_config_revision_id=7,
    credential=MarginCashCredentialRevision(
        "public-key-revision", _WALLET, "kraken", "api_key_secret", datetime.fromtimestamp(90, UTC)
    ),
    venue_account_state_public_id="opening-state",
    venue_account_observation_id=10,
    terminal_receipt_id="opening-receipt",
    terminal_receipt=_OPENING_RECEIPT,
    cutoff=Decimal("100"),
    source_watermark=0,
    source_chain_tip=execution_chain_genesis(_WALLET, "kraken", "live"),
)
_CLOSING = replace(
    _OPENING,
    public_id="closing",
    venue_account_state_public_id="closing-state",
    venue_account_observation_id=11,
    terminal_receipt_id="closing-receipt",
    terminal_receipt=_CLOSING_RECEIPT,
    cutoff=Decimal("120.999999999999"),
    source_watermark=2,
    source_chain_tip="c" * 64,
)
_PROOF = MarginCashCertificateLineage(
    public_id="comparison",
    method_config_public_id="margin-config",
    opening=_OPENING,
    closing=_CLOSING,
    native_manifest_ref="native-window",
    evaluation_status="matched",
    authoritative_until=datetime.fromtimestamp(150, UTC),
)
_STORED_CERTIFICATE: MarginCashCertificateRow = {
    "public_id": _PROOF.public_id,
    "opening_cut_public_id": _PROOF.opening.public_id,
    "closing_cut_public_id": _PROOF.closing.public_id,
    "method_config_public_id": _PROOF.method_config_public_id,
    "native_manifest_ref": _PROOF.native_manifest_ref,
    "evaluation_status": _PROOF.evaluation_status,
    "authoritative_until": _PROOF.authoritative_until,
}
_FULL: PortfolioReconciliationEvaluationRow = {
    "wallet_public_id": _WALLET,
    "exchange": "kraken",
    "mode": "live",
    "method": "margin_ledger_replay",
    "evaluation_status": "matched",
    "venue_account_state_public_id": "closing-state",
    "venue_account_observation_id": 11,
    "account_authoritative_until": datetime.fromtimestamp(140, UTC),
    "source_watermark_kind": "scope_sequence",
    "source_watermark": 2,
    "source_chain_tip": "c" * 64,
    "margin_certificate_public_id": "comparison",
    "anchor_public_id": "opening",
    "expected_json": "{}",
    "actual_json": "{}",
    "difference_json": "{}",
    "tolerance_json": "{}",
    "error": None,
    "session_id": "session",
    "sequence_id": 1,
    "bus_time": datetime.fromtimestamp(121, UTC),
}
_INCOMPLETE: PortfolioReconciliationEvaluationRow = {
    **_FULL,
    "evaluation_status": "incomplete",
    "venue_account_state_public_id": None,
    "venue_account_observation_id": None,
    "account_authoritative_until": None,
    "source_watermark_kind": None,
    "source_watermark": None,
    "source_chain_tip": None,
    "margin_certificate_public_id": None,
    "anchor_public_id": None,
    "expected_json": None,
    "actual_json": None,
    "difference_json": None,
    "tolerance_json": None,
    "error": "uncertified_cut",
}


def _validate(
    evaluation: PortfolioReconciliationEvaluationRow = _FULL,
    proof: MarginCashCertificateLineage | None = _PROOF,
    *,
    active_config_public_id: str | None = "margin-config",
    active_config_revision_id: int | None = 7,
) -> None:
    """Validate the normal synthetic link with the specified changes."""
    validate_margin_cash_lineage(
        evaluation,
        proof,
        active_config_public_id=active_config_public_id,
        active_config_revision_id=active_config_revision_id,
    )


def _stored_cut(cut: MarginCashCutLineage, *, is_opening: bool) -> MarginCashCutRow:
    """Model the cut a stored certificate resolves without real account data."""
    return {
        "public_id": cut.public_id,
        "wallet_public_id": cut.wallet_public_id,
        "exchange": cut.credential.exchange,
        "mode": "live",
        "method_config_public_id": _PROOF.method_config_public_id,
        "method_config_revision_id": cut.method_config_revision_id,
        "opening_generation_public_id": cut.opening_generation_public_id,
        "account_scope": cut.account_scope,
        "credential_public_id": cut.credential.public_id,
        "credential_timestamp": cut.credential.timestamp,
        "venue_account_state_public_id": cut.venue_account_state_public_id,
        "venue_account_observation_id": cut.venue_account_observation_id,
        "terminal_receipt_id": cut.terminal_receipt_id,
        "cutoff_text": str(cut.cutoff),
        "source_watermark": cut.source_watermark,
        "source_chain_tip": cut.source_chain_tip,
        "balances_json": "[]",
        "is_opening": is_opening,
    }


def test_stored_certificate_recovers_exact_cut_lineage() -> None:
    """Recover the exact cash lineage from stored rows.

    Given: A stored certificate, its two cuts, and a high-precision closing cutoff.
    When: The stored rows are converted to lineage and checked against the verdict.
    Then: The complete proof agrees, including the exact cutoff and native manifest.
    """
    proof = margin_cash_certificate_lineage(
        _STORED_CERTIFICATE,
        _stored_cut(_OPENING, is_opening=True),
        _stored_cut(_CLOSING, is_opening=False),
        opening_receipt=_OPENING_RECEIPT,
        closing_receipt=_CLOSING_RECEIPT,
    )
    assert proof == _PROOF
    _validate(proof=proof)


_STORED_CLOSING = _stored_cut(_CLOSING, is_opening=False)


def test_promoted_closing_preserves_origin_and_certifies_new_generation() -> None:
    """Use an unchanged matched closing as the new certificate's opening.

    Given: The previous closing cut, its exact promotion, and a distinct later cut.
    When: The later certificate binds to the promoted cut's public ID.
    Then: The later verdict resolves while the reused cut retains its source generation.
    """
    promoted = replace(_CLOSING, opening_generation_public_id=_OPENING.public_id)
    next_receipt = replace(_CLOSING_RECEIPT, observation_id="next-receipt", window_end=135)
    closing = replace(
        promoted,
        public_id="next-cut",
        opening_generation_public_id=promoted.public_id,
        venue_account_observation_id=12,
        terminal_receipt_id=next_receipt.observation_id,
        cutoff=Decimal("130"),
    )
    certificate: MarginCashCertificateRow = {
        **_STORED_CERTIFICATE,
        "public_id": "next-comparison",
        "opening_cut_public_id": promoted.public_id,
        "closing_cut_public_id": closing.public_id,
    }
    promotion = MarginCashOpeningPromotion(promoted.public_id, _OPENING.public_id, _PROOF.public_id)
    proof = margin_cash_certificate_lineage(
        certificate,
        _stored_cut(promoted, is_opening=False),
        _stored_cut(closing, is_opening=False),
        opening_receipt=_CLOSING_RECEIPT,
        closing_receipt=next_receipt,
        opening_promotion=promotion,
    )
    evaluation: PortfolioReconciliationEvaluationRow = {
        **_FULL,
        "anchor_public_id": promoted.public_id,
        "margin_certificate_public_id": certificate["public_id"],
        "venue_account_observation_id": 12,
        "bus_time": datetime.fromtimestamp(132, UTC),
    }
    assert proof.opening_promotion == promotion
    assert proof.opening.opening_generation_public_id == _OPENING.public_id
    _validate(evaluation, proof)
    with pytest.raises(RuntimeError, match="promotion does not match certified lineage"):
        _validate(
            evaluation,
            replace(
                proof,
                opening_promotion=replace(
                    promotion, source_certificate_public_id=certificate["public_id"]
                ),
            ),
        )


@pytest.mark.parametrize(
    "relation", ["matched", "mismatched", "different_head", "different_method", "other_certificate"]
)
def test_read_grace_is_specific_to_the_promoted_matched_certificate(relation: str) -> None:
    """Identify the only transition eligible to preserve the original matched view.

    Given: A stored cash certificate and the current opening transition.
    When: The reader evaluates the exact predecessor, closing cut and method relation.
    Then: Only promotion of this matched closing qualifies for the original authority.
    """
    config = str(uuid7())
    lineage = replace(_PROOF, method_config_public_id=config)
    scope = MarginCashOpeningScope(_WALLET, config, _CLOSING.method_config_revision_id)
    head = MarginCashOpeningTransition(scope, _CLOSING.public_id, _OPENING.public_id)
    promotion = MarginCashOpeningPromotion(
        _CLOSING.public_id, _OPENING.public_id, lineage.public_id
    )
    if relation == "mismatched":
        lineage = replace(lineage, evaluation_status="mismatched")
    elif relation == "different_head":
        head = replace(head, opening_cut_public_id="different-closing")
    elif relation == "different_method":
        head = replace(head, scope=replace(scope, method_config_public_id=str(uuid7())))
    elif relation == "other_certificate":
        promotion = replace(promotion, source_certificate_public_id="foreign-certificate")
    assert margin_cash_read_retains_opening(head, lineage, promotion) is (relation == "matched")


@pytest.mark.parametrize(
    ("closing", "reason"),
    [
        ({**_STORED_CLOSING, "public_id": "wrong-cut"}, "different cuts"),
        ({**_STORED_CLOSING, "method_config_public_id": "wrong-config"}, "different configuration"),
        ({**_STORED_CLOSING, "is_opening": True}, "invalid cut roles"),
        ({**_STORED_CLOSING, "mode": "paper"}, "must be live"),
        ({**_STORED_CLOSING, "cutoff_text": "no cutoff"}, "not a decimal"),
        ({**_STORED_CLOSING, "cutoff_text": "1_2_1"}, "not a decimal"),
        ({**_STORED_CLOSING, "cutoff_text": "0" * 65}, "not a decimal"),
    ],
)
def test_stored_certificate_rejects_malformed_cut(closing: MarginCashCutRow, reason: str) -> None:
    """Reject invalid stored links before building a proof.

    Given: An opening cut and a closing row with an invalid link, role, mode, or cutoff.
    When: The stored certificate resolves those cuts.
    Then: Lineage reconstruction refuses the malformed row with the expected reason.
    """
    with pytest.raises(RuntimeError, match=reason):
        margin_cash_certificate_lineage(
            _STORED_CERTIFICATE,
            _stored_cut(_OPENING, is_opening=True),
            closing,
            opening_receipt=_OPENING_RECEIPT,
            closing_receipt=_CLOSING_RECEIPT,
        )


@pytest.mark.parametrize(
    ("receipt", "reason"),
    [
        (replace(_CLOSING_RECEIPT, observation_id="foreign-receipt"), "foreign terminal receipt"),
        (replace(_CLOSING_RECEIPT, wallet_public_id="foreign-wallet"), "foreign terminal receipt"),
        (replace(_CLOSING_RECEIPT, exchange="other-exchange"), "foreign terminal receipt"),
        (replace(_CLOSING_RECEIPT, mode="paper"), "foreign terminal receipt"),
        (
            replace(_CLOSING_RECEIPT, evidence_status="ledger_backlog"),
            "incomplete terminal receipt",
        ),
        (replace(_CLOSING_RECEIPT, window_start=121), "does not cover the cut"),
        (replace(_CLOSING_RECEIPT, window_end=120), "does not cover the cut"),
        (replace(_CLOSING_RECEIPT, window_start=True), "does not cover the cut"),
        (replace(_CLOSING_RECEIPT, window_end=True), "does not cover the cut"),
    ],
)
def test_resolved_cut_requires_its_terminal_receipt(
    receipt: MarginCashTerminalReceipt, reason: str
) -> None:
    """Require a successful receipt from the cut's own scope and window.

    Given: Stored cut rows and a terminal receipt with foreign scope or incomplete coverage.
    When: The resolved proof is checked against the evaluation.
    Then: The receipt cannot certify the cut.
    """
    proof = margin_cash_certificate_lineage(
        _STORED_CERTIFICATE,
        _stored_cut(_OPENING, is_opening=True),
        _STORED_CLOSING,
        opening_receipt=_OPENING_RECEIPT,
        closing_receipt=receipt,
    )
    with pytest.raises(RuntimeError, match=reason):
        _validate(proof=proof)


@pytest.mark.parametrize(
    ("window_start", "window_end", "covers_cut"),
    [(120, 121, True), (121, 122, False), (121, 121, False)],
)
def test_native_receipt_excludes_its_start_and_includes_its_end(
    window_start: int, window_end: int, covers_cut: bool
) -> None:
    """Use Kraken's native window boundary at the cut timestamp.

    Given: A cut exactly at a receipt's opening or closing boundary.
    When: The verdict's terminal receipt is validated.
    Then: The receipt covers the cut at its closing boundary only.
    """
    receipt = replace(_CLOSING_RECEIPT, window_start=window_start, window_end=window_end)
    proof = replace(
        _PROOF,
        closing=replace(_CLOSING, cutoff=Decimal("121"), terminal_receipt=receipt),
    )
    if covers_cut:
        _validate(proof=proof)
    else:
        with pytest.raises(RuntimeError, match="does not cover the cut"):
            _validate(proof=proof)


def test_full_margin_verdict_requires_native_manifest_reference() -> None:
    """Require a native manifest on a full verdict.

    Given: Valid local execution provenance and a certificate with a blank manifest reference.
    When: The full margin verdict is validated.
    Then: The missing venue manifest prevents the verdict from acquiring authority.
    """
    with pytest.raises(RuntimeError, match="requires its native manifest"):
        _validate(proof=replace(_PROOF, native_manifest_ref=" "))


@pytest.mark.parametrize("status", ["matched", "mismatched"])
def test_full_margin_verdict_uses_an_ordered_opening_and_closing(
    status: Literal["matched", "mismatched"],
) -> None:
    """Accept both full outcomes with the same certified cuts.

    Given: An empty local prefix at opening and a later closing cut with executions.
    When: A matched or mismatched verdict references those exact cuts.
    Then: The ordered proof validates for either outcome.
    """
    _validate({**_FULL, "evaluation_status": status}, replace(_PROOF, evaluation_status=status))


def test_full_margin_verdict_cannot_change_the_stored_outcome() -> None:
    """Keep the stored comparison outcome bound to a verdict.

    Given: A stored matching certificate and an otherwise identical mismatching verdict.
    When: The verdict's proof is validated.
    Then: The stored matching certificate cannot authorize the mismatching verdict.
    """
    with pytest.raises(RuntimeError, match="differs from its certified outcome"):
        _validate({**_FULL, "evaluation_status": "mismatched"})


def test_empty_prefix_can_stay_empty_between_observations() -> None:
    """Accept a later observation with no new executions.

    Given: Two distinct certified observations with the same empty local prefix and genesis tip.
    When: The full verdict references the closing observation and its zero watermark.
    Then: The unchanged prefix validates.
    """
    _validate(
        {**_FULL, "source_watermark": 0, "source_chain_tip": _OPENING.source_chain_tip},
        replace(
            _PROOF,
            closing=replace(
                _CLOSING, source_watermark=0, source_chain_tip=_OPENING.source_chain_tip
            ),
        ),
    )


@pytest.mark.parametrize(
    ("proof", "linked_id", "config_id"),
    [
        (None, "comparison", "margin-config"),
        (_PROOF, None, "margin-config"),
        (_PROOF, "foreign-comparison", "margin-config"),
        (_PROOF, "comparison", None),
        (_PROOF, "comparison", "different-config"),
    ],
)
def test_full_margin_verdict_requires_exact_certificate_and_config(
    proof: MarginCashCertificateLineage | None, linked_id: str | None, config_id: str | None
) -> None:
    """Require the exact certificate and active configuration.

    Given: A full verdict with missing proof or a missing or foreign certificate or config ID.
    When: The stored links are validated.
    Then: The verdict is refused with the certificate and configuration error.
    """
    with pytest.raises(RuntimeError, match="exact certificate and configuration"):
        _validate(
            {**_FULL, "margin_certificate_public_id": linked_id},
            proof,
            active_config_public_id=config_id,
        )


@pytest.mark.parametrize("revision_id", [None, True, 8])
def test_exact_active_revision_is_required_even_with_the_same_public_config_id(
    revision_id: int | None,
) -> None:
    """Require the physical revision behind a stable configuration ID.

    Given: A verdict and certificate that identify the correct public configuration.
    When: The supplied configuration revision is absent, invalid or different.
    Then: The validation refuses the certificate for the active configuration.
    """
    with pytest.raises(RuntimeError, match="exact certificate and configuration"):
        _validate(active_config_revision_id=revision_id)


@pytest.mark.parametrize(
    ("cut", "reason"),
    [
        (replace(_CLOSING, terminal_receipt_id=" "), "missing source identity"),
        (replace(_CLOSING, opening_generation_public_id=" "), "missing source identity"),
        (replace(_CLOSING, method_config_revision_id=0), "invalid method revision"),
        (replace(_CLOSING, method_config_revision_id=True), "invalid method revision"),
        (replace(_CLOSING, wallet_public_id="other"), "foreign credential or wallet"),
        (replace(_CLOSING, cutoff=Decimal("NaN")), "invalid cutoff or credential clock"),
        (replace(_CLOSING, cutoff=Decimal("-1")), "invalid cutoff or credential clock"),
        (replace(_CLOSING, cutoff=Decimal("89")), "invalid cutoff or credential clock"),
        (
            replace(
                _CLOSING, credential=replace(_CLOSING.credential, timestamp=datetime(2000, 1, 1))
            ),
            "invalid cutoff or credential clock",
        ),
        (replace(_CLOSING, venue_account_observation_id=0), "invalid account attempt"),
        (replace(_CLOSING, source_watermark=-1), "invalid execution watermark"),
        (replace(_CLOSING, source_chain_tip="not-a-tip"), "invalid execution chain tip"),
        (replace(_CLOSING, source_watermark=0), "wrong empty-chain tip"),
        (
            replace(_CLOSING, source_chain_tip=_OPENING.source_chain_tip),
            "uses the empty-chain tip after executions",
        ),
    ],
)
def test_invalid_cut_is_rejected_before_it_can_contribute(
    cut: MarginCashCutLineage, reason: str
) -> None:
    """Reject an invalid closing cut.

    Given: A closing cut with invalid source identity, clock, attempt, watermark, or chain tip.
    When: The validator checks the proof for a full verdict.
    Then: The invalid cut is refused with its specific error.
    """
    with pytest.raises(RuntimeError, match=reason):
        _validate(proof=replace(_PROOF, closing=cut))


def test_empty_local_prefix_must_name_a_scope_that_can_be_folded() -> None:
    """Refuse an empty prefix with an invalid wallet identity.

    Given: A zero opening watermark and a valid-looking digest linked to a malformed wallet ID.
    When: The validator derives the wallet's genesis tip.
    Then: The malformed identity prevents the empty chain from being certified.
    """
    credential = replace(_OPENING.credential, wallet_public_id="malformed")
    proof = replace(
        _PROOF, opening=replace(_OPENING, wallet_public_id="malformed", credential=credential)
    )
    with pytest.raises(RuntimeError, match="cannot identify the local chain"):
        _validate({**_FULL, "wallet_public_id": "malformed"}, proof)


@pytest.mark.parametrize(
    ("proof", "reason"),
    [
        (
            replace(
                _PROOF, closing=replace(_CLOSING, opening_generation_public_id="other-generation")
            ),
            "disagree on opening generation or method revision",
        ),
        (
            replace(_PROOF, closing=replace(_CLOSING, method_config_revision_id=8)),
            "disagree on opening generation or method revision",
        ),
        (
            replace(_PROOF, closing=replace(_CLOSING, account_scope="other-account")),
            "disagree on account scope or credential revision",
        ),
        (
            replace(
                _PROOF,
                closing=replace(
                    _CLOSING,
                    credential=replace(
                        _CLOSING.credential, timestamp=datetime.fromtimestamp(91, UTC)
                    ),
                ),
            ),
            "disagree on account scope or credential revision",
        ),
        (
            replace(_PROOF, closing=replace(_CLOSING, public_id=_OPENING.public_id)),
            "requires distinct ordered cuts",
        ),
        (
            replace(_PROOF, closing=replace(_CLOSING, venue_account_observation_id=10)),
            "requires distinct ordered cuts",
        ),
        (
            replace(_PROOF, closing=replace(_CLOSING, venue_account_observation_id=3)),
            "requires distinct ordered cuts",
        ),
        (
            replace(
                _PROOF,
                closing=replace(
                    _CLOSING,
                    cutoff=_OPENING.cutoff,
                    terminal_receipt=replace(_CLOSING_RECEIPT, window_start=99),
                ),
            ),
            "requires distinct ordered cuts",
        ),
        (
            replace(
                _PROOF, opening=replace(_OPENING, source_watermark=3, source_chain_tip="d" * 64)
            ),
            "reverses the local execution prefix",
        ),
        (
            replace(
                _PROOF, opening=replace(_OPENING, source_watermark=2, source_chain_tip="d" * 64)
            ),
            "disagree on local execution prefix progression",
        ),
        (
            replace(
                _PROOF, opening=replace(_OPENING, source_watermark=1, source_chain_tip="c" * 64)
            ),
            "disagree on local execution prefix progression",
        ),
    ],
)
def test_two_cuts_must_share_identity_and_show_forward_progress(
    proof: MarginCashCertificateLineage, reason: str
) -> None:
    """Require consistent identity and ordering across the cuts.

    Given: A proof with mismatched account identity, duplicate cuts, or inconsistent prefix progress.
    When: The validator compares the opening and closing cuts.
    Then: It refuses the pair with the error for that inconsistency.
    """
    with pytest.raises(RuntimeError, match=reason):
        _validate(proof=proof)


def test_full_margin_links_every_field_of_its_closing_observation() -> None:
    """Bind every full verdict to its exact certified observations.

    Given: A valid proof and verdict variants with changed links or paper mode.
    When: Each variant is validated against that proof.
    Then: Each changed link is refused and paper mode cannot use the live proof.
    """
    changed: list[PortfolioReconciliationEvaluationRow] = [
        {**_FULL, "anchor_public_id": "another-opening"},
        {**_FULL, "venue_account_state_public_id": "another-closing-state"},
        {**_FULL, "venue_account_observation_id": 12},
        {**_FULL, "source_watermark_kind": "other-kind"},
        {**_FULL, "source_watermark": 3},
        {**_FULL, "source_chain_tip": "a" * 64},
    ]
    for evaluation in changed:
        with pytest.raises(RuntimeError, match="does not match certified cut lineage"):
            _validate(evaluation)
    with pytest.raises(RuntimeError, match="requires a live Kraken account"):
        _validate({**_FULL, "mode": "paper"})


def test_boolean_attempt_and_watermark_are_not_integers_for_linkage() -> None:
    """Reject boolean substitutes for integer evidence.

    Given: A boolean attempt ID or a boolean watermark numerically equal to the certified integer.
    When: The closing linkage is checked.
    Then: The validator rejects the boolean field.
    """
    with pytest.raises(RuntimeError, match="does not match certified cut lineage"):
        _validate({**_FULL, "venue_account_observation_id": True})
    watermark = replace(_PROOF, closing=replace(_CLOSING, source_watermark=1))
    with pytest.raises(RuntimeError, match="does not match certified cut lineage"):
        _validate({**_FULL, "source_watermark": True}, watermark)


def test_margin_verdict_cannot_widen_or_precede_its_proof() -> None:
    """Restrict the verdict to the proof's validity window.

    Given: Variants with an absent, naive, expired, or overlong deadline, or a fractional future cutoff.
    When: The validator checks the timing of the verdict against the proof.
    Then: Each invalid timeline is refused.
    """
    for deadline in (None, datetime(2000, 1, 1)):
        with pytest.raises(RuntimeError, match="no valid authority deadline"):
            _validate({**_FULL, "account_authoritative_until": deadline})
    for deadline in (datetime.fromtimestamp(120, UTC), datetime.fromtimestamp(151, UTC)):
        with pytest.raises(RuntimeError, match="exceeds its certified authority window"):
            _validate({**_FULL, "account_authoritative_until": deadline})
    future = replace(_PROOF, closing=replace(_CLOSING, cutoff=Decimal("121.0000000000001")))
    with pytest.raises(RuntimeError, match="exceeds its certified authority window"):
        _validate(proof=future)


def test_nonfull_margin_and_unrelated_methods_never_acquire_margin_proof() -> None:
    """Keep full margin proof off verdicts that cannot use it.

    Given: Incomplete margin and unrelated futures verdicts with and without attached margin evidence.
    When: The cash lineage validator examines them.
    Then: Normal verdicts pass, and attached full margin evidence is refused.
    """
    _validate(_INCOMPLETE, None)
    nonmargin: PortfolioReconciliationEvaluationRow = {
        **_FULL,
        "method": "futures_position",
        "margin_certificate_public_id": None,
    }
    _validate(nonmargin, None)
    for evaluation in (nonmargin, _INCOMPLETE):
        with pytest.raises(RuntimeError, match="cannot carry"):
            _validate(evaluation)
        with pytest.raises(RuntimeError, match="cannot carry"):
            _validate({**evaluation, "margin_certificate_public_id": "foreign-comparison"}, None)
    with pytest.raises(RuntimeError, match="non-full margin verdict cannot carry"):
        _validate({**_INCOMPLETE, "source_chain_tip": "a" * 64}, None)
    with pytest.raises(RuntimeError, match="non-full margin verdict cannot carry"):
        _validate({**_INCOMPLETE, "anchor_public_id": "opening"}, None)
