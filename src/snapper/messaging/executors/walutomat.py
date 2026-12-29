"""Walutomat order execution service.

Processes order requests, reports fills, and runs the read-only opening
history and active-order scan for unanchored Walutomat FX accounts.
"""

import asyncio
import json
import time
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import ClassVar
from typing import Final

from loguru import logger

from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SINCE
from snapper.application.portfolio.walutomat_venue_scan import WalutomatActiveOrderEntry
from snapper.application.portfolio.walutomat_venue_scan import WalutomatHistoryWindowRead
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanInput
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVerifiedVenueScanReport
from snapper.application.portfolio.walutomat_venue_scan import evaluate_walutomat_venue_scan
from snapper.application.portfolio.walutomat_venue_scan import verify_two_walutomat_venue_scans
from snapper.application.process_manager.registry import register_process
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import _PortfolioReconciliationWork

_OPENING_SCAN_PASS_TIMEOUT_S: Final = 15.0
"""Wall-clock time limit for a single read-only opening history scan pass."""

_OPENING_SCAN_RETRY_COOLDOWN_S: Final = 600.0
"""Minimum monotonic pause (10 minutes) after any incomplete or refused scan attempt."""


def _native_balance_totals(entries: list[NativeBalanceEntry]) -> dict[str, Decimal]:
    """Convert native balance entries into validated finite per-currency ``Decimal`` totals."""
    totals: dict[str, Decimal] = {}
    for entry in entries:
        currency = entry.currency
        if (
            not currency
            or not currency.isascii()
            or not currency.isalpha()
            or currency != currency.strip().upper()
        ):
            raise ValueError(f"Walutomat balance row has invalid currency {currency!r}")
        if currency in totals:
            raise ValueError(f"Walutomat balances returned duplicate currency {currency}")
        amount = (
            Decimal(entry.total_decimal)
            if entry.total_decimal is not None
            else Decimal(str(entry.total))
        )
        if not amount.is_finite():
            raise ValueError(f"Walutomat balance for {currency} is non-finite")
        totals[currency] = amount
    return totals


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

    def __init__(self, wallet_public_id: str = "") -> None:
        """Initialize the Walutomat order executor and single-flight scan state.

        Args:
            wallet_public_id: Multi-tenant routing key for this wallet instance.
        """
        super().__init__(wallet_public_id=wallet_public_id)
        self._last_verified_scan_key: tuple[int, str, str] | None = None
        self._next_opening_scan_retry_at: float | None = None
        self._opening_scan_in_flight: bool = False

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
    ) -> tuple[
        int | None,
        int | None,
        dict[str, Decimal] | None,
        tuple[WalutomatActiveOrderEntry, ...] | None,
        WalutomatHistoryWindowRead | None,
    ]:
        """Read bracketed history tip, balances, open orders, and history window."""
        tip_before = await client.read_account_history_tip(1)
        tip_before_id = None if tip_before is None else tip_before.item_id
        target_end = tip_before_id if end_item_id is None else end_item_id
        balances: dict[str, Decimal] | None = None
        try:
            balances = _native_balance_totals(await client.read_native_balances())
        except Exception as exc:
            logger.warning(f"[walutomat] opening history scan balances read degraded: {exc}")
        active_orders: tuple[WalutomatActiveOrderEntry, ...] | None = None
        try:
            active_orders = await client.read_active_orders_for_scan()
        except Exception as exc:
            logger.warning(f"[walutomat] opening history scan active-orders read degraded: {exc}")
        history: WalutomatHistoryWindowRead | None = None
        try:
            history = await client.read_account_history_back_to(since, end_item_id=target_end)
        except Exception as exc:
            logger.warning(f"[walutomat] opening history scan history read degraded: {exc}")
        tip_after = await client.read_account_history_tip(1)
        tip_after_id = None if tip_after is None else tip_after.item_id
        return tip_before_id, tip_after_id, balances, active_orders, history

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
        """
        if not self.wallet_public_id:
            raise RuntimeError("WalutomatOrderExecutor opening scan requires wallet_public_id")
        client = self.exchange_client
        if client is None:
            raise RuntimeError("WalutomatOrderExecutor opening scan requires exchange_client")
        repository = self._require_sqlalchemy_repository()
        since_utc = since.astimezone(UTC)
        async with asyncio.timeout(_OPENING_SCAN_PASS_TIMEOUT_S):
            tip_before_id, tip_after_id, balances, active_orders, history = (
                await self._read_scan_venue_evidence(client, end_item_id, since_utc)
            )
            population = await repository.get_spot_anchor_owned_order_population(
                self.wallet_public_id,
                ExchangeEnum.WALUTOMAT.value,
                mode,
            )
        revision = self.loaded_credential_revision()
        return evaluate_walutomat_venue_scan(
            WalutomatVenueScanInput(
                wallet_public_id=self.wallet_public_id,
                credential_public_id=None if revision is None else revision.public_id,
                credential_revision_timestamp=None if revision is None else revision.timestamp,
                credential_type=None if revision is None else revision.credential_type,
                mode=mode,
                population=population,
                tip_before_item_id=tip_before_id,
                tip_after_item_id=tip_after_id,
                venue_balances=balances,
                active_orders=active_orders,
                history=history,
                since=since_utc,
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
        return verify_two_walutomat_venue_scans(first, second)

    async def _maybe_bootstrap_spot_anchor(
        self,
        work: _PortfolioReconciliationWork,
        evaluated_at: datetime,
    ) -> None:
        """Run the standard anchor bootstrap and at most one single-flight opening scan."""
        await super()._maybe_bootstrap_spot_anchor(work, evaluated_at)
        capture = work.cursor_capture
        revision = self.loaded_credential_revision()
        if capture is None or not self.wallet_public_id or revision is None:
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
            existing = await repository.get_spot_reconciliation_anchor(
                self.wallet_public_id,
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
            if verified.verified_clean:
                self._last_verified_scan_key = scan_key
                self._next_opening_scan_retry_at = None
            else:
                self._next_opening_scan_retry_at = time.monotonic() + _OPENING_SCAN_RETRY_COOLDOWN_S
            summary_json = json.dumps(
                verified.to_public_log_summary(),
                sort_keys=True,
                separators=(",", ":"),
            )
            logger.info(f"[walutomat] opening history scan result: {summary_json}")
        except Exception as exc:
            self._next_opening_scan_retry_at = time.monotonic() + _OPENING_SCAN_RETRY_COOLDOWN_S
            logger.warning(f"[walutomat] opening history scan degraded: {exc}")
        finally:
            self._opening_scan_in_flight = False
