"""Walutomat order execution service.

Processes order requests, reports fills, and runs the read-only opening
history and active-order scan for unanchored Walutomat FX accounts.
"""

import asyncio
import json
import time
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import ClassVar
from typing import Final

from loguru import logger
from sqlalchemy.exc import DBAPIError

from snapper.application.portfolio import walutomat_opening_proof
from snapper.application.portfolio.spot_anchor_bootstrap import SpotAnchorNotCertifiableError
from snapper.application.portfolio.spot_anchor_bootstrap import build_spot_anchor
from snapper.application.portfolio.walutomat_scan_receipt import write_walutomat_scan_receipt
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SINCE
from snapper.application.portfolio.walutomat_venue_scan import WalutomatActiveOrderEntry
from snapper.application.portfolio.walutomat_venue_scan import WalutomatBalanceEntry
from snapper.application.portfolio.walutomat_venue_scan import WalutomatBoundaryEvidence
from snapper.application.portfolio.walutomat_venue_scan import WalutomatHistoryWindowRead
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanInput
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVerifiedVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import (
    evaluate_walutomat_venue_scan_with_receipt,
)
from snapper.application.portfolio.walutomat_venue_scan import is_supported_walutomat_decimal
from snapper.application.portfolio.walutomat_venue_scan import verify_two_walutomat_venue_scans
from snapper.application.portfolio.walutomat_venue_scan import walutomat_boundary_target
from snapper.application.process_manager.registry import register_process
from snapper.config.credentials import CredentialVersion
from snapper.config.settings import get_bootstrap_settings
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import WalutomatOpeningGuard
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.infrastructure.exchanges.implementations.walutomat import _parse_walutomat_decimal
from snapper.infrastructure.exchanges.implementations.walutomat import walutomat_scan_reads
from snapper.messaging.executors.base import _PORTFOLIO_RECONCILIATION_TIMEOUT_S
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import _PortfolioReconciliationWork

_OPENING_SCAN_PASS_TIMEOUT_S: Final = 15.0
"""Wall-clock limit for the anchor lookup or one read-only opening history scan pass."""

_OPENING_SCAN_RETRY_COOLDOWN_S: Final = 600.0
"""Minimum monotonic pause (10 minutes) after any incomplete or refused scan attempt."""


def _opening_failure_reason(exc: Exception) -> str:
    """Name a failed opening attempt without exposing the error's message.

    Args:
        exc: Error that ended the attempt.

    Returns:
        A fixed reason code. ``sources_busy`` means that another writer had one
        of the rows or tables that the insertion locks without waiting.
    """
    if isinstance(exc, walutomat_opening_proof.WalutomatOpeningRefusedError):
        return exc.reason
    if isinstance(exc, TimeoutError):
        return "scan_timeout"
    if isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None) == "55P03":
        return "sources_busy"
    return "opening_scan_failed"


async def _write_private_opening_receipt(directory: str, digest: str, canonical: bytes) -> None:
    """Persist audit evidence outside the order and scan coroutines.

    Args:
        directory: Configured private directory for opening scan receipts.
        digest: Digest of the verified pair.
        canonical: Sensitive canonical bytes bound to that digest.
    """
    with suppress(Exception):
        await asyncio.to_thread(write_walutomat_scan_receipt, Path(directory), digest, canonical)


def _parse_balance_component(raw: str | None, currency: str) -> Decimal:
    """Parse and range-check one exact decimal balance component."""
    if raw is None:
        raise ValueError("Walutomat balance row missing exact decimal string")
    amount = _parse_walutomat_decimal(raw, expected_currency=currency)
    if not is_supported_walutomat_decimal(amount):
        raise ValueError("Walutomat balance amount is non-finite or out of bounds")
    return amount


def _native_balance_snapshots(
    entries: list[NativeBalanceEntry],
) -> dict[str, WalutomatBalanceEntry]:
    """Convert native balance rows into validated per-currency ``Decimal`` splits."""
    snapshots: dict[str, WalutomatBalanceEntry] = {}
    for entry in entries:
        currency = entry.currency
        if (
            not currency
            or not currency.isascii()
            or not currency.isalpha()
            or currency != currency.strip().upper()
        ):
            raise ValueError("Walutomat balance row has invalid currency")
        if currency in snapshots:
            raise ValueError("Walutomat balances returned duplicate currency")
        snapshots[currency] = WalutomatBalanceEntry(
            total=_parse_balance_component(entry.total_decimal, currency),
            available=_parse_balance_component(entry.free_decimal, currency),
            reserved=_parse_balance_component(entry.used_decimal, currency),
        )
    return snapshots


@dataclass(frozen=True)
class _VenueScanEvidence:
    """Raw venue evidence collected during one bracketed opening scan pass."""

    tip_before: VenueAccountHistoryTip | None
    tip_after: VenueAccountHistoryTip | None
    tip_read_failed: bool
    balances: dict[str, WalutomatBalanceEntry] | None
    active_orders: tuple[WalutomatActiveOrderEntry, ...] | None
    history: WalutomatHistoryWindowRead | None
    boundary: WalutomatBoundaryEvidence | None


def _is_pinned_window(history: WalutomatHistoryWindowRead, tip: VenueAccountHistoryTip) -> bool:
    """Check that the completed walk still starts at the opening scan's pinned tip."""
    return (
        history.date_from_complete
        and history.end_item_found
        and history.end_item_id == tip.item_id
        and (history.reached_before_since or history.reached_genesis)
        and bool(history.unfiltered_rows)
        and history.unfiltered_rows[0].item.item_id == tip.item_id
        and tip.items == (history.unfiltered_rows[0].item,)
    )


async def _read_boundary_evidence(
    client: WalutomatExchangeClient,
    history: WalutomatHistoryWindowRead,
    tip: VenueAccountHistoryTip,
    since: datetime,
) -> WalutomatBoundaryEvidence | None:
    """Read the wider history and closed order for a unique pre-window candidate.

    Args:
        client: Client bound to the current scan pass.
        history: Primary window retained for evaluation even if these reads fail.
        tip: Opening tip shared by both history walks.
        since: Inclusive UTC lower bound of the primary window.

    Returns:
        Supplementary evidence for validation, or None if either read is unusable.
    """
    try:
        if not _is_pinned_window(history, tip):
            return None
        target = walutomat_boundary_target(history, since)
        if target is None:
            return None
        order_id, earlier_since = target
        wider = await client.read_account_history_back_to(earlier_since, end_item_id=tip.item_id)
        if not _is_pinned_window(wider, tip):
            return None
        order = await client.read_closed_boundary_order(order_id)
        if order is None:
            return None
        return WalutomatBoundaryEvidence(history=wider, order=order)
    except Exception as exc:
        logger.warning(
            f"[walutomat] opening history scan degraded: "
            f"reason=boundary_read_failed error_type={type(exc).__name__}"
        )
        return None


def _scoped_walutomat_revision(
    wallet_public_id: str,
    revision: CredentialVersion | None,
) -> CredentialVersion | None:
    """Return ``revision`` only when it matches ``wallet_public_id`` and ``walutomat``."""
    if (
        revision is None
        or revision.wallet_public_id != wallet_public_id
        or revision.exchange != ExchangeEnum.WALUTOMAT.value
    ):
        return None
    return revision


@register_process(
    "executor_walutomat",
    description="Walutomat order executor",
    priority=30,
    role=ProcessRoleEnum.CORE,
    tags=("execution", "orders", "walutomat"),
    enabled=False,
    mode=ProcessModeEnum.THREAD,
)
class WalutomatOrderExecutor(ExchangeExecutorService[WalutomatExchangeClient]):
    """Order executor for Walutomat exchange.

    Processes order requests and submits them to the Walutomat API. The
    client polls REST, so its cancellation frames are not private stream
    confirmations.
    """

    PRIVATE_TERMINAL_STREAM: ClassVar[bool] = False

    @staticmethod
    def _spot_anchor_second_read(
        entries: list[NativeBalanceEntry],
    ) -> tuple[dict[str, Decimal], dict[str, Decimal] | None]:
        """Require one exact, independently usable Walutomat balance per currency."""
        snapshots = _native_balance_snapshots(entries)
        if any(entry.numeric_provenance != "venue_raw" for entry in entries) or any(
            row.available != row.total for row in snapshots.values()
        ):
            return {}, None
        return (
            {currency: row.total for currency, row in snapshots.items()},
            {currency: row.reserved for currency, row in snapshots.items()},
        )

    def __init__(self, wallet_public_id: str = "") -> None:
        """Initialize the Walutomat order executor and single-flight scan state.

        Args:
            wallet_public_id: Multi-tenant routing key for this wallet instance.
        """
        super().__init__(wallet_public_id=wallet_public_id)
        self._last_verified_scan_key: tuple[int, str, str] | None = None
        self._next_opening_scan_retry_at: float | None = None
        self._opening_scan_in_flight: bool = False
        self._opening_scan_receipt_task: asyncio.Task[None] | None = None

    def _create_exchange_client(self) -> WalutomatExchangeClient:
        """Create the Walutomat exchange client.

        Reads ``api_key`` / ``private_key_pem`` from the per-wallet
        ``wallet_credentials`` envelope (``credential_type="rsa_pem"``)
        resolved by the base-class ``_resolve_credentials`` call
        during ``start()``.
        """
        repository = get_repository(self.settings.db_url)
        if self._credentials is None:
            raise RuntimeError(
                "WalutomatOrderExecutor: credentials not resolved. "
                "Ensure wallet_public_id is set and wallet_credentials "
                "contains a row for exchange='walutomat', or inject "
                "self._credentials directly in tests before calling start()."
            )
        return WalutomatExchangeClient(
            api_key=self._credentials["api_key"],
            private_key_data=self._credentials["private_key_pem"],
            repository=repository,
        )

    def _get_exchange_name(self) -> OrderExchange:
        return ExchangeEnum.WALUTOMAT

    async def _read_scan_venue_evidence(
        self,
        client: WalutomatExchangeClient,
        end_item_id: int | None,
        since: datetime,
        *,
        revision_available: bool,
    ) -> _VenueScanEvidence:
        """Read bracketed history tip, balances, open orders, and history window."""
        with walutomat_scan_reads():
            tip_read_failed = False
            tip_before: VenueAccountHistoryTip | None = None
            try:
                tip_before = await client.read_account_history_tip(1)
            except Exception as exc:
                tip_read_failed = True
                logger.warning(
                    f"[walutomat] opening history scan degraded: "
                    f"reason=tip_before_read_failed error_type={type(exc).__name__}"
                )
            tip_before_id = None if tip_before is None else tip_before.item_id
            target_end = tip_before_id if end_item_id is None else end_item_id
            balances: dict[str, WalutomatBalanceEntry] | None = None
            try:
                balances = _native_balance_snapshots(await client.read_native_balances())
            except Exception as exc:
                logger.warning(
                    f"[walutomat] opening history scan degraded: "
                    f"reason=balances_read_failed error_type={type(exc).__name__}"
                )
            active_orders: tuple[WalutomatActiveOrderEntry, ...] | None = None
            try:
                active_orders = await client.read_active_orders_for_scan()
            except Exception as exc:
                logger.warning(
                    f"[walutomat] opening history scan degraded: "
                    f"reason=active_orders_read_failed error_type={type(exc).__name__}"
                )
            history: WalutomatHistoryWindowRead | None = None
            try:
                history = await client.read_account_history_back_to(since, end_item_id=target_end)
            except Exception as exc:
                logger.warning(
                    f"[walutomat] opening history scan degraded: "
                    f"reason=history_read_failed error_type={type(exc).__name__}"
                )
            boundary = None
            if (
                revision_available
                and tip_before is not None
                and tip_before.item_id == target_end
                and balances
                and all(
                    balance.reserved == 0 and balance.available == balance.total >= 0
                    for balance in balances.values()
                )
                and active_orders == ()
                and history is not None
            ):
                boundary = await _read_boundary_evidence(client, history, tip_before, since)
            tip_after: VenueAccountHistoryTip | None = None
            try:
                tip_after = await client.read_account_history_tip(1)
            except Exception as exc:
                tip_read_failed = True
                logger.warning(
                    f"[walutomat] opening history scan degraded: "
                    f"reason=tip_after_read_failed error_type={type(exc).__name__}"
                )
        return _VenueScanEvidence(
            tip_before=tip_before,
            tip_after=tip_after,
            tip_read_failed=tip_read_failed,
            balances=balances,
            active_orders=active_orders,
            history=history,
            boundary=boundary,
        )

    async def run_opening_history_scan(
        self,
        *,
        mode: str = "live",
        end_item_id: int | None = None,
        since: datetime = WALUTOMAT_SCAN_SINCE,
    ) -> WalutomatVenueScanReport:
        """Run one time-bounded read-only history and active-order scan.

        Args:
            mode: Execution mode scope (``live`` or ``paper``).
            end_item_id: Optional inclusive upper ``historyItemId`` bound.
            since: Inclusive UTC lower timestamp bound.

        Returns:
            Evaluated Walutomat opening scan report.

        Raises:
            ValueError: If the lower timestamp bound has no UTC offset.
            RuntimeError: If the executor has no wallet or exchange client.
        """
        report, _ = await self._opening_history_scan(mode, end_item_id, since)
        return report

    async def _opening_history_scan(
        self, mode: str, end_item_id: int | None, since: datetime
    ) -> tuple[WalutomatVenueScanReport, bytes]:
        """Evaluate one bracketed scan and return the report and canonical input."""
        if since.utcoffset() is None:
            raise ValueError("Walutomat opening scan requires a timezone-aware since bound")
        wallet_before = self.wallet_public_id
        if not wallet_before:
            raise RuntimeError("WalutomatOrderExecutor opening scan requires wallet_public_id")
        client_before = self.exchange_client
        if client_before is None:
            raise RuntimeError("WalutomatOrderExecutor opening scan requires exchange_client")
        revision_before = _scoped_walutomat_revision(
            wallet_before, self.loaded_credential_revision()
        )
        repository = self._require_sqlalchemy_repository()
        since_utc = since.astimezone(UTC)
        async with asyncio.timeout(_OPENING_SCAN_PASS_TIMEOUT_S):
            evidence = await self._read_scan_venue_evidence(
                client_before,
                end_item_id,
                since_utc,
                revision_available=revision_before is not None,
            )
            population = await repository.get_spot_anchor_owned_order_population(
                wallet_before,
                ExchangeEnum.WALUTOMAT.value,
                mode,
            )
        revision_after = _scoped_walutomat_revision(
            self.wallet_public_id, self.loaded_credential_revision()
        )
        identity_stable = (
            self.wallet_public_id == wallet_before
            and self.exchange_client is client_before
            and revision_before == revision_after
        )
        revision = revision_before if identity_stable else None
        return evaluate_walutomat_venue_scan_with_receipt(
            WalutomatVenueScanInput(
                wallet_public_id=wallet_before,
                credential_public_id=None if revision is None else revision.public_id,
                credential_revision_timestamp=None if revision is None else revision.timestamp,
                credential_type=None if revision is None else revision.credential_type,
                mode=mode,
                population=population,
                tip_before=evidence.tip_before,
                tip_after=evidence.tip_after,
                tip_read_failed=evidence.tip_read_failed,
                venue_balances=evidence.balances,
                active_orders=evidence.active_orders,
                history=evidence.history,
                since=since_utc,
                boundary=evidence.boundary,
            )
        )

    async def run_verified_opening_history_scan(
        self,
        *,
        mode: str = "live",
        end_item_id: int | None = None,
        since: datetime = WALUTOMAT_SCAN_SINCE,
    ) -> WalutomatVerifiedVenueScanReport:
        """Run two back-to-back scans pinned to the same ``end_item_id`` and compare digests.

        Args:
            mode: Execution mode scope (``live`` or ``paper``).
            end_item_id: Optional inclusive upper ``historyItemId`` bound.
            since: Inclusive UTC lower timestamp bound.

        Returns:
            Two-pass verification report comparing both scan digests.
        """
        wallet_before = self.wallet_public_id
        client_before = self.exchange_client
        revision_before = _scoped_walutomat_revision(
            wallet_before, self.loaded_credential_revision()
        )
        directory = get_bootstrap_settings().walutomat_private_scan_receipt_dir
        canonical = None
        if directory:
            first, canonical = await self._opening_history_scan(mode, end_item_id, since)
        else:
            first = await self.run_opening_history_scan(
                mode=mode,
                end_item_id=end_item_id,
                since=since,
            )
        pinned_end = first.end_item_id if end_item_id is None else end_item_id
        second = await self.run_opening_history_scan(
            mode=mode,
            end_item_id=pinned_end,
            since=since,
        )
        verified = verify_two_walutomat_venue_scans(first, second)
        revision_after = _scoped_walutomat_revision(
            self.wallet_public_id, self.loaded_credential_revision()
        )
        if (
            self.wallet_public_id != wallet_before
            or self.exchange_client is not client_before
            or revision_before is None
            or revision_after != revision_before
        ):
            return replace(
                verified,
                repeat_digest_matched=False,
                both_passes_complete=False,
                verified_clean=False,
            )
        if canonical is not None and verified.verified_clean:
            self._schedule_opening_scan_receipt(directory, first.scan_digest, canonical)
        return verified

    def _schedule_opening_scan_receipt(self, directory: str, digest: str, canonical: bytes) -> None:
        """Keep at most one private file write active on this executor."""
        task = self._opening_scan_receipt_task
        if task is None or task.done():
            self._opening_scan_receipt_task = asyncio.create_task(
                _write_private_opening_receipt(directory, digest, canonical)
            )

    async def _seal_reviewed_opening(
        self,
        work: _PortfolioReconciliationWork,
        evaluated_at: datetime,
        revision: CredentialVersion,
        verified: WalutomatVerifiedVenueScanReport,
    ) -> bool:
        """Bind this scan to new seal reads and the last database check at insertion."""
        binding = verified.first._opening_binding
        if binding is None:
            return False
        client = self.exchange_client
        repository = self._require_sqlalchemy_repository()
        observation = await self._gather_spot_anchor_observation(work, evaluated_at)
        if (
            observation is None
            or observation.ownership is None
            or self.exchange_client is not client
            or self.repository is not repository
            or self.wallet_public_id != revision.wallet_public_id
            or self.loaded_credential_revision() != revision
        ):
            return False
        proven = walutomat_opening_proof.reviewed_walutomat_opening(verified, observation, revision)
        if proven is None:
            logger.info("[walutomat] opening scan does not match the current observation")
            return False
        try:
            anchor = build_spot_anchor(proven)
        except SpotAnchorNotCertifiableError as exc:
            logger.info(f"[walutomat] spot anchor not certifiable: {list(exc.refusals)}")
            return False
        guard = WalutomatOpeningGuard(
            population=observation.ownership,
            revision=revision,
            scan_digest=verified.first.scan_digest,
            binding=binding,
        )
        await repository.record_spot_reconciliation_anchor(anchor, opening_guard=guard)
        logger.info("[walutomat] sealed a reviewed opening, awaiting independent reconciliation")
        return True

    async def _finish_opening_scan(
        self,
        work: _PortfolioReconciliationWork,
        evaluated_at: datetime,
        revision: CredentialVersion,
        verified: WalutomatVerifiedVenueScanReport,
    ) -> bool:
        """A clean scan is only a diagnostic unless reviewed for this precise opening."""
        summary_json = json.dumps(
            verified.to_public_log_summary(), sort_keys=True, separators=(",", ":")
        )
        logger.info(f"[walutomat] opening history scan result: {summary_json}")
        if not verified.verified_clean:
            return False
        reviewed = walutomat_opening_proof.REVIEWED_WALUTOMAT_OPENING_DIGESTS
        if verified.first.scan_digest not in reviewed:
            return not reviewed
        async with asyncio.timeout(_PORTFOLIO_RECONCILIATION_TIMEOUT_S):
            return await self._seal_reviewed_opening(work, evaluated_at, revision, verified)

    async def _maybe_bootstrap_spot_anchor(
        self,
        work: _PortfolioReconciliationWork,
        evaluated_at: datetime,
    ) -> None:
        """Use only the current two-pass scan for a reviewed, wallet-scoped opening."""
        if not walutomat_opening_proof.REVIEWED_WALUTOMAT_OPENING_DIGESTS:
            await super()._maybe_bootstrap_spot_anchor(work, evaluated_at)
        capture = work.cursor_capture
        wallet_id = self.wallet_public_id
        revision = _scoped_walutomat_revision(wallet_id, self.loaded_credential_revision())
        if capture is None or not wallet_id or revision is None or work.identity[0] != wallet_id:
            return
        scan_key = (
            capture.tip.item_id,
            revision.public_id,
            revision.timestamp.astimezone(UTC).isoformat(),
        )
        if self._last_verified_scan_key == scan_key or self._opening_scan_in_flight:
            return
        retry_at = self._next_opening_scan_retry_at
        if retry_at is not None and time.monotonic() < retry_at:
            return
        self._opening_scan_in_flight = True
        try:
            repository = self._require_sqlalchemy_repository()
            async with asyncio.timeout(_OPENING_SCAN_PASS_TIMEOUT_S):
                existing = await repository.get_spot_reconciliation_anchor(
                    wallet_id,
                    work.identity[1],
                    work.identity[2],
                )
            if existing is not None:
                self._last_verified_scan_key = scan_key
                self._next_opening_scan_retry_at = None
                return
            verified = await self.run_verified_opening_history_scan(
                mode=work.identity[2],
                end_item_id=capture.tip.item_id,
            )
            if await self._finish_opening_scan(work, evaluated_at, revision, verified):
                self._last_verified_scan_key = scan_key
                self._next_opening_scan_retry_at = None
            else:
                self._next_opening_scan_retry_at = time.monotonic() + _OPENING_SCAN_RETRY_COOLDOWN_S
        except Exception as exc:
            self._next_opening_scan_retry_at = time.monotonic() + _OPENING_SCAN_RETRY_COOLDOWN_S
            reason = _opening_failure_reason(exc)
            logger.warning(
                f"[walutomat] opening history scan degraded: "
                f"reason={reason} error_type={type(exc).__name__}"
            )
        finally:
            self._opening_scan_in_flight = False
