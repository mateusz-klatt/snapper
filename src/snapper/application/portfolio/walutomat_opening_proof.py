"""Bind a reviewed Walutomat scan to one candidate opening observation."""

from dataclasses import replace
from datetime import datetime
from typing import Final
from typing import Literal
from typing import Protocol

from snapper.application.portfolio.spot_anchor_bootstrap import SpotAnchorObservation
from snapper.application.portfolio.spot_anchor_ownership import never_submitted_document
from snapper.application.portfolio.spot_anchor_ownership import own_submit_unresolved
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_CLEAN_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SINCE
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVerifiedVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import _population_digest
from snapper.application.portfolio.walutomat_venue_scan import _WalutomatOpeningBinding
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.repository_types import SpotOwnedOrderPopulation

REVIEWED_WALUTOMAT_OPENING_DIGESTS: Final[frozenset[str]] = frozenset(
    {"6ffa620f1aa5e948c91ed537ace32efbc371a70dee55f74c712f3b269916f3e2"}
)
"""Exact full scan digests independently reviewed for this opening, including command history."""

type WalutomatOpeningRefusal = Literal[
    "wallet_busy",
    "guard_required",
    "guard_scope",
    "digest_not_reviewed",
    "provenance",
    "credential_scope",
    "credential_changed",
    "balance_observation_changed",
    "scan_scope",
    "scan_balances",
    "population_changed",
    "execution_watermark",
]
"""Fixed names for the checks that can refuse an opening, safe to log."""


class WalutomatOpeningRefusedError(RuntimeError):
    """The database refused to store an opening for one named reason."""

    def __init__(self, reason: WalutomatOpeningRefusal, message: str) -> None:
        """Keep the reason apart from the message, which is never logged.

        Args:
            reason: Name of the check that refused the opening.
            message: Description for callers and tests.
        """
        super().__init__(message)
        self.reason: WalutomatOpeningRefusal = reason


class WalutomatOpeningRevision(Protocol):
    """Public identity of the credential revision used for the live observation."""

    @property
    def public_id(self) -> str:
        """Identify the selected credential.

        Returns:
            Its public identifier.
        """
        ...

    @property
    def wallet_public_id(self) -> str:
        """Identify the owning wallet.

        Returns:
            The wallet's public identifier.
        """
        ...

    @property
    def exchange(self) -> str:
        """Identify the exchange of the selected credential.

        Returns:
            The lowercase exchange name.
        """
        ...

    @property
    def credential_type(self) -> str:
        """Identify the active credential type.

        Returns:
            The public credential type name.
        """
        ...

    @property
    def timestamp(self) -> datetime:
        """Identify the loaded revision.

        Returns:
            The exact revision timestamp.
        """
        ...


def _clean_pass(report: WalutomatVenueScanReport, binding: _WalutomatOpeningBinding) -> bool:
    """Check all independent pass conditions before using a reviewed digest."""
    return (
        report._opening_binding == binding
        and report.scan_digest == binding.scan_digest
        and report.since == WALUTOMAT_SCAN_SINCE
        and report.verdict == WALUTOMAT_CLEAN_VERDICT
        and not report.refusals
        and report.reads_complete
        and report.is_current_tip
        and report.end_item_id == report.valid_through_item_id == binding.end_item_id
        and report.active_order_count == 0
        and 0 < report.owned_order_count == report.calibrated_owned_order_count
    )


def _scope_matches(
    binding: _WalutomatOpeningBinding,
    observation: SpotAnchorObservation,
    revision: WalutomatOpeningRevision,
) -> bool:
    """Bind the live wallet and loaded revision to the observed and confirmed history tip."""
    tip = observation.tip_0
    return (
        observation.exchange == revision.exchange == "walutomat"
        and observation.mode == binding.mode == "live"
        and observation.wallet_public_id == revision.wallet_public_id == binding.wallet_public_id
        and revision.public_id == binding.credential_public_id
        and revision.timestamp == binding.credential_revision_timestamp
        and revision.credential_type == binding.credential_type == "rsa_pem"
        and tip is not None
        and bool(tip.page)
        and tip.page[0].item_id == tip.item_id == observation.tip_1_item_id == binding.end_item_id
    )


def _balances_match(binding: _WalutomatOpeningBinding, observation: SpotAnchorObservation) -> bool:
    """Require the complete currency sets, exact totals and explicit zero reserves twice."""
    second = observation.balances_reserved_2
    if second is None:
        return False
    totals = dict(binding.totals)
    reserved = dict(binding.reserved)
    return (
        all(value.is_finite() for value in observation.balances_1.values())
        and all(value.is_finite() for value in observation.balances_2.values())
        and all(value.is_zero() for value in observation.balances_reserved.values())
        and all(value.is_zero() for value in second.values())
        and totals == observation.balances_1 == observation.balances_2
        and reserved == observation.balances_reserved == second
    )


def _seal_population(
    report: WalutomatVenueScanReport, population: SpotOwnedOrderPopulation
) -> SpotOwnedOrderPopulation | None:
    """Rebuild only the reviewed exclusions and retain the standard lineage gate."""
    commands = population["commands"]
    eligible = tuple(cmd for cmd in commands if never_submitted_document(cmd) is not None)
    failed = sum(cmd["status"] == TradeCommandStatusEnum.FAILED.value for cmd in eligible)
    if (
        len(population["owned_order_ids"]) != report.owned_order_count
        or failed != report.pre_venue_failed_command_count
        or len(eligible) - failed != report.scanned_refused_command_count
        or len({cmd["public_id"] for cmd in commands}) != len(commands)
        or len({cmd["client_order_id"] for cmd in commands}) != len(commands)
    ):
        return None
    scoped: SpotOwnedOrderPopulation = {
        **population,
        "excluded_command_public_ids": frozenset(cmd["public_id"] for cmd in eligible),
        "excluded_client_order_ids": frozenset(cmd["client_order_id"] for cmd in eligible),
    }
    return None if own_submit_unresolved(scoped) else scoped


def reviewed_walutomat_opening(
    report: WalutomatVerifiedVenueScanReport,
    observation: SpotAnchorObservation,
    revision: WalutomatOpeningRevision,
) -> SpotAnchorObservation | None:
    """Apply a reviewed history window only to its matching opening observation.

    The caller must still run the normal spot anchor checks, including the seal
    page, execution witnesses and watermark, and revalidate the evidence on write.

    Args:
        report: Two scans of the same pinned history through its current tip.
        observation: Candidate seal with the original owned-order population.
        revision: Public identity of the currently loaded credential revision.

    Returns:
        A copy with seal-local ownership evidence, or None when any binding fails.
    """
    binding = report.first._opening_binding
    population = observation.ownership
    if (
        binding is None
        or population is None
        or binding.scan_digest not in REVIEWED_WALUTOMAT_OPENING_DIGESTS
        or not report.verified_clean
        or not report.repeat_digest_matched
        or not report.both_passes_complete
        or not _clean_pass(report.first, binding)
        or not _clean_pass(report.second, binding)
        or report.first != report.second
    ):
        return None
    if (
        not _scope_matches(binding, observation, revision)
        or not _balances_match(binding, observation)
        or _population_digest(population) != binding.population_digest
    ):
        return None
    scoped = _seal_population(report.first, population)
    if scoped is None:
        return None
    return replace(
        observation,
        ownership=scoped,
        ownership_guarantee_version=f"walutomat-window-v1:{binding.scan_digest}",
    )
