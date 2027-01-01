"""Synthetic tests for the one-observation Walutomat opening proof."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.portfolio import walutomat_opening_proof as proof
from snapper.application.portfolio.spot_anchor_assembly import venue_history_tip_from_raw
from snapper.application.portfolio.spot_anchor_bootstrap import SpotAnchorObservation
from snapper.application.portfolio.spot_anchor_bootstrap import build_spot_anchor
from snapper.application.portfolio.spot_anchor_bootstrap import spot_anchor_bootstrap_refusals
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SINCE
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanInput
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVerifiedVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import evaluate_walutomat_venue_scan
from snapper.application.portfolio.walutomat_venue_scan import verify_two_walutomat_venue_scans
from snapper.config.credentials import CredentialVersion
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from tests.application.portfolio.test_spot_anchor_bootstrap import _BASELINE
from tests.application.portfolio.test_walutomat_venue_scan import _clean_four_order_scan_input

_REVISION = CredentialVersion(
    public_id="cred-test-1",
    wallet_public_id="wallet-test-1",
    exchange="walutomat",
    credential_type="rsa_pem",
    timestamp=WALUTOMAT_SCAN_SINCE,
)


def _observation(scan: WalutomatVenueScanInput) -> SpotAnchorObservation:
    """Gather two balance reads, four execution witnesses and the unmodified snapshot."""
    assert scan.history is not None
    page = VenueAccountHistoryTip(
        item_id=500,
        items=tuple(row.item for row in scan.history.unfiltered_rows),
        reached_genesis=False,
    )
    totals = {"EUR": Decimal("139.80"), "PLN": Decimal("0")}
    reserved = dict.fromkeys(totals, Decimal("0"))
    return replace(
        _BASELINE,
        wallet_public_id=scan.wallet_public_id,
        ownership=scan.population,
        ownership_guarantee_version=None,
        balances_1=totals,
        balances_2=dict(totals),
        balances_reserved=reserved,
        balances_reserved_2=dict(reserved),
        tip_0=venue_history_tip_from_raw(page),
        tip_1_item_id=page.item_id,
        history_window_reached_genesis=False,
        source_watermark=4,
        precision_certified=dict.fromkeys(totals, True),
        execution_witnesses={
            1: frozenset({440, 439}),
            2: frozenset({450, 449}),
            3: frozenset({460, 459}),
            4: frozenset({490, 489}),
        },
    )


def _review(
    monkeypatch: pytest.MonkeyPatch, scan: WalutomatVenueScanInput
) -> WalutomatVerifiedVenueScanReport:
    """Pin only the synthetic two-pass digest for the lifetime of this test."""
    report = verify_two_walutomat_venue_scans(
        evaluate_walutomat_venue_scan(scan), evaluate_walutomat_venue_scan(scan)
    )
    assert report.verified_clean
    monkeypatch.setattr(
        proof, "REVIEWED_WALUTOMAT_OPENING_DIGESTS", frozenset({report.first.scan_digest})
    )
    return report


def test_only_the_reviewed_production_receipt_is_configured() -> None:
    """Restrict deployment to the independently reviewed receipt.

    Given: The deployed proof allowlist.
    When: The reviewed opening is enabled.
    Then: The allowlist contains exactly the reviewed digest.
    """
    assert (
        frozenset({"6ffa620f1aa5e948c91ed537ace32efbc371a70dee55f74c712f3b269916f3e2"})
        == proof.REVIEWED_WALUTOMAT_OPENING_DIGESTS
    )


def test_unreviewed_scan_keeps_the_gate_closed_and_evidence_private(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A complete scan cannot grant itself approval.

    Given: Two clean reads of a synthetic wallet.
    When: The configured receipt differs or the allowlist is empty.
    Then: The seal refuses and neither log serialization nor repr exposes the binding.

    Args:
        monkeypatch: Disable the review allowlist for the second check.
    """
    scan = _clean_four_order_scan_input()
    report = verify_two_walutomat_venue_scans(
        evaluate_walutomat_venue_scan(scan), evaluate_walutomat_venue_scan(scan)
    )
    assert report.verified_clean
    assert report.first._opening_binding is not None
    assert proof.reviewed_walutomat_opening(report, _observation(scan), _REVISION) is None
    monkeypatch.setattr(proof, "REVIEWED_WALUTOMAT_OPENING_DIGESTS", frozenset())
    assert proof.reviewed_walutomat_opening(report, _observation(scan), _REVISION) is None
    rendered = f"{report!r} {report.to_public_log_summary()} {report.first._opening_binding!r}"
    for private in ("_opening_binding", "wallet-test-1", "cred-test-1", "139.80", "sub-refused"):
        assert private not in rendered


def test_only_reviewed_commands_are_excluded_for_one_seal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The reviewed window supplies exactly the missing ownership evidence.

    Given: Four calibrated orders, one failed command and two rejected commands.
    When: Both scans and the seal agree on every reviewed fact.
    Then: The copied observation certifies and the original stays unresolved.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    observed = _observation(scan)
    scoped = proof.reviewed_walutomat_opening(report, observed, _REVISION)
    assert scoped is not None and scoped.ownership is not None
    assert scoped.ownership_guarantee_version == f"walutomat-window-v1:{report.first.scan_digest}"
    assert scoped.ownership is not scan.population
    assert scoped.ownership["excluded_command_public_ids"] == {
        "cmd-refused-20",
        "cmd-refused-30",
        "cmd-refused-40",
    }
    assert scoped.ownership["excluded_client_order_ids"] == {
        "sub-refused-20",
        "sub-refused-30",
        "sub-refused-40",
    }
    assert build_spot_anchor(scoped)["source_watermark"] == 4
    assert observed.ownership_guarantee_version is None
    assert not scan.population["excluded_command_public_ids"]
    assert not scan.population["excluded_client_order_ids"]
    assert "own_submit_unresolved" in spot_anchor_bootstrap_refusals(observed)


def test_seal_page_and_witness_checks_remain_in_force(monkeypatch: pytest.MonkeyPatch) -> None:
    """Local exclusions retain the independent page checks.

    Given: A matching reviewed window and balances.
    When: The subsequent page names an excluded submit id and a witness is absent.
    Then: Both contradictions remain visible to the bootstrap gate.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    observed = _observation(scan)
    tip = observed.tip_0
    assert tip is not None
    page = (*tip.page[:-1], replace(tip.page[-1], submit_id="sub-refused-30"))
    observed = replace(observed, tip_0=replace(tip, page=page), witness_refusals=None)
    scoped = proof.reviewed_walutomat_opening(report, observed, _REVISION)
    assert scoped is not None
    reasons = spot_anchor_bootstrap_refusals(scoped)
    assert "never_submitted_command_on_venue" in reasons
    assert "venue_fill_not_ingested" in reasons


def test_a_pin_cannot_broaden_the_scan_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the fixed history window can produce the binding.

    Given: A clean scan with the lower bound shifted by one second.
    When: Even that report's exact digest is approved.
    Then: The scan has no opening binding and cannot certify the observation.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = replace(
        _clean_four_order_scan_input(), since=WALUTOMAT_SCAN_SINCE + timedelta(seconds=1)
    )
    report = _review(monkeypatch, scan)
    assert report.first._opening_binding is None
    assert proof.reviewed_walutomat_opening(report, _observation(scan), _REVISION) is None


def test_review_does_not_replace_pass_verification(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reported success and an approved digest alone are insufficient.

    Given: A reviewed clean pair.
    When: Either pass, its binding, its control evidence or its verification changes.
    Then: No local exclusion or ownership guarantee is returned.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    observed = _observation(scan)
    for altered in (
        replace(report, repeat_digest_matched=False),
        replace(report, both_passes_complete=False),
        replace(report, verified_clean=False),
    ):
        assert proof.reviewed_walutomat_opening(altered, observed, _REVISION) is None
    first = report.first
    for changed in (
        replace(first, _opening_binding=None),
        replace(first, scan_digest="0" * 64),
        replace(first, reads_complete=False),
        replace(first, is_current_tip=False),
        replace(first, since=first.since - timedelta(seconds=1)),
        replace(first, end_item_id=501),
        replace(first, valid_through_item_id=499),
        replace(first, refusals=("order_lineage_incomplete",)),
        replace(first, verdict="refused"),
        replace(first, active_order_count=1),
        replace(first, calibrated_owned_order_count=0),
        replace(first, owned_order_count=3, calibrated_owned_order_count=3),
        replace(first, pre_venue_failed_command_count=0),
        replace(first, scanned_refused_command_count=1),
        replace(first, verified_boundary_row_count=2),
    ):
        for altered in (
            replace(report, first=changed),
            replace(report, second=changed),
        ):
            assert proof.reviewed_walutomat_opening(altered, observed, _REVISION) is None
    for counterfeit in (
        replace(first, pre_venue_failed_command_count=0),
        replace(first, scanned_refused_command_count=1),
        replace(first, owned_order_count=3, calibrated_owned_order_count=3),
    ):
        forged = replace(report, first=counterfeit, second=counterfeit)
        assert proof.reviewed_walutomat_opening(forged, observed, _REVISION) is None


def test_revision_wallet_and_both_cursors_must_match(monkeypatch: pytest.MonkeyPatch) -> None:
    """The proof cannot be reused after a scope or history change.

    Given: A matching reviewed pair.
    When: The loaded revision, account, mode, page head or confirming cursor changes.
    Then: Every affected observation refuses without altering the original.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    observed = _observation(scan)
    for revision in (
        replace(_REVISION, public_id="rotated"),
        replace(_REVISION, wallet_public_id="another"),
        replace(_REVISION, exchange="kraken"),
        replace(_REVISION, credential_type="other"),
        replace(_REVISION, timestamp=_REVISION.timestamp + timedelta(microseconds=1)),
    ):
        assert proof.reviewed_walutomat_opening(report, observed, revision) is None
    tip = observed.tip_0
    assert tip is not None
    for changed in (
        replace(observed, wallet_public_id="another"),
        replace(observed, mode="paper"),
        replace(observed, exchange="kraken"),
        replace(observed, tip_0=None),
        replace(observed, tip_0=replace(tip, page=())),
        replace(observed, tip_0=replace(tip, page=tip.page[1:])),
        replace(observed, tip_0=replace(tip, item_id=501)),
        replace(observed, tip_1_item_id=501),
        replace(observed, tip_1_item_id=None),
        replace(observed, ownership=None),
    ):
        assert proof.reviewed_walutomat_opening(report, changed, _REVISION) is None


def test_each_exact_balance_map_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing zero, an extra asset or even agreeing changed totals invalidate the scan.

    Given: A reviewed scan with two explicit zero reserves.
    When: An asset, total or reserve changes on either read.
    Then: The complete comparison fails closed, including for nonfinite amounts.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    observed = _observation(scan)
    altered = {**observed.balances_1, "EUR": Decimal("139.8001")}
    nonfinite = {**observed.balances_1, "EUR": Decimal("sNaN")}
    reserved = {**observed.balances_reserved, "EUR": Decimal("1.00")}
    extra = {**observed.balances_reserved, "GBP": Decimal("0")}
    for changed in (
        replace(observed, balances_1=altered),
        replace(observed, balances_2=altered),
        replace(observed, balances_1=altered, balances_2=altered),
        replace(observed, balances_1=nonfinite),
        replace(observed, balances_2=nonfinite),
        replace(observed, balances_1={"EUR": Decimal("139.8")}),
        replace(observed, balances_2={**observed.balances_1, "GBP": Decimal("0")}),
        replace(observed, balances_reserved=reserved),
        replace(observed, balances_reserved_2=reserved),
        replace(observed, balances_reserved_2=None),
        replace(observed, balances_reserved_2={"EUR": Decimal("0")}),
        replace(observed, balances_reserved=extra, balances_reserved_2=extra),
    ):
        assert proof.reviewed_walutomat_opening(report, changed, _REVISION) is None


def test_complete_population_is_frozen_across_the_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """The canonical population protects facts outside the never-submitted document.

    Given: A reviewed scan whose input population is reused by the observer.
    When: Only audit timing, a linked event or command lineage is changed in place.
    Then: The original frozen evidence cannot be updated through a mutable reference.

    Args:
        monkeypatch: Scope the review to the synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    observed = _observation(scan)
    command = scan.population["commands"][-1]
    candidate = command["candidate"]
    assert candidate is not None
    delta = timedelta(microseconds=1)
    candidate["audit"]["created_at"] += delta
    assert proof.reviewed_walutomat_opening(report, observed, _REVISION) is None
    candidate["audit"]["created_at"] -= delta
    candidate["venue_events"][0]["received_at"] += delta
    assert proof.reviewed_walutomat_opening(report, observed, _REVISION) is None
    candidate["venue_events"][0]["received_at"] -= delta
    assert proof.reviewed_walutomat_opening(report, observed, _REVISION) is not None
    scan.population["retired_command_public_ids"] = ("lost",)
    assert proof.reviewed_walutomat_opening(report, observed, _REVISION) is None


def test_copying_a_pin_onto_another_clean_scan_cannot_authorize_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The digest also belongs to each private binding.

    Given: An independently reviewed scan and a later clean scan after command audit drift.
    When: The public digest of both later passes is replaced with the reviewed digest.
    Then: Matching the later population cannot make the transplanted digest authoritative.

    Args:
        monkeypatch: Scope the review to the original synthetic scan.
    """
    scan = _clean_four_order_scan_input()
    reviewed = _review(monkeypatch, scan)
    candidate = scan.population["commands"][-1]["candidate"]
    assert candidate is not None
    candidate["audit"]["attempt_count"] += 1
    later = evaluate_walutomat_venue_scan(scan)
    assert later.scan_digest != reviewed.first.scan_digest
    impostor = replace(later, scan_digest=reviewed.first.scan_digest)
    forged = verify_two_walutomat_venue_scans(impostor, replace(impostor))
    assert forged.verified_clean
    assert proof.reviewed_walutomat_opening(forged, _observation(scan), _REVISION) is None


def test_exclusions_cannot_alias_commands_or_hide_lineage(monkeypatch: pytest.MonkeyPatch) -> None:
    """The local exclusion set preserves one-to-one command identity and Order lineage.

    Given: Reviewed commands with known dispositions.
    When: Two excluded commands share an identity or the lineage gate independently refuses.
    Then: Neither case can produce an eligible ownership snapshot.

    Args:
        monkeypatch: Scope the review to synthetic scans.
    """
    scan = _clean_four_order_scan_input()
    commands = scan.population["commands"]
    commands[-1]["public_id"] = commands[-2]["public_id"]
    report = _review(monkeypatch, scan)
    assert proof.reviewed_walutomat_opening(report, _observation(scan), _REVISION) is None
    scan = _clean_four_order_scan_input()
    report = _review(monkeypatch, scan)
    scan.population["retired_command_public_ids"] = ("lost",)
    assert proof._seal_population(report.first, scan.population) is None
