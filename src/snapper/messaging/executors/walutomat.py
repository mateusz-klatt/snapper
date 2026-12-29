"""Walutomat order execution service.

Processes order requests, reports fills, and runs the read-only opening
history and active-order scan for unanchored Walutomat FX accounts.
"""

import json
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import ClassVar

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


def _native_balance_totals(entries: list[NativeBalanceEntry]) -> dict[str, Decimal]:
    """Convert native balance entries into exact per-currency ``Decimal`` totals."""
    return {
        entry.currency: (
            Decimal(entry.total_decimal)
            if entry.total_decimal is not None
            else Decimal(str(entry.total))
        )
        for entry in entries
    }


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
    _last_verified_scan_key: tuple[int, str | None] | None = None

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
        """Run one read-only history and active-order scan through the executor's client.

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
        tip_before_id, tip_after_id, balances, active_orders, history = (
            await self._read_scan_venue_evidence(client, end_item_id, since.astimezone(UTC))
        )
        population = await repository.get_spot_anchor_owned_order_population(
            self.wallet_public_id,
            ExchangeEnum.WALUTOMAT.value,
            mode,
        )
        credential_revision = self.loaded_credential_revision()
        credential_public_id = (
            None if credential_revision is None else credential_revision.public_id
        )
        return evaluate_walutomat_venue_scan(
            WalutomatVenueScanInput(
                wallet_public_id=self.wallet_public_id,
                credential_public_id=credential_public_id,
                mode=mode,
                population=population,
                tip_before_item_id=tip_before_id,
                tip_after_item_id=tip_after_id,
                venue_balances=balances,
                active_orders=active_orders,
                history=history,
                since=since.astimezone(UTC),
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
        """Run the standard anchor bootstrap and log one verified opening scan per tip."""
        await super()._maybe_bootstrap_spot_anchor(work, evaluated_at)
        capture = work.cursor_capture
        if capture is None or not self.wallet_public_id:
            return
        credential_revision = self.loaded_credential_revision()
        credential_id = None if credential_revision is None else credential_revision.public_id
        scan_key = (capture.tip.item_id, credential_id)
        if self._last_verified_scan_key == scan_key:
            return
        try:
            repository = self._require_sqlalchemy_repository()
            existing = await repository.get_spot_reconciliation_anchor(
                self.wallet_public_id,
                work.identity[1],
                work.identity[2],
            )
            if existing is not None:
                self._last_verified_scan_key = scan_key
                return
            verified = await self.run_verified_opening_history_scan(
                mode=work.identity[2],
                end_item_id=capture.tip.item_id,
            )
            if verified.repeat_digest_matched and "venue_history_advanced" not in (
                *verified.first.refusals,
                *verified.second.refusals,
            ):
                self._last_verified_scan_key = scan_key
            summary_json = json.dumps(
                verified.to_public_log_summary(),
                sort_keys=True,
                separators=(",", ":"),
            )
            logger.info(f"[walutomat] opening history scan result: {summary_json}")
        except Exception as exc:
            logger.warning(f"[walutomat] opening history scan degraded: {exc}")
