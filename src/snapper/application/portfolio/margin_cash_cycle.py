"""Own a single Kraken cash candidate from account observation to settlement.

Only the observer that captured the reading can present its ID for publication.
A pending row left behind by a crash carries no such permission. It is retained
for audit and can only be expired by a subsequent cycle.
"""

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timedelta

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.margin_cash_observation import PendingMarginRead
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.config.credentials import CredentialVersion
from snapper.data.margin_capture_binding import MarginCaptureIdentity
from snapper.data.margin_cash_pending import MarginCashPendingDisposition
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_pending import list_expired_margin_cash_pending
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.margin_cash_pending import record_margin_cash_pending_disposition
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient

_MAX_REFUSED_CAPTURE_BYTES = 128 * 1024


@dataclass(frozen=True, slots=True)
class MarginCashWatch:
    """Keep the original order generation and client across the entire account poll."""

    client: KrakenExchangeClient
    credential: CredentialVersion | None
    order_changed: Callable[[], bool]
    new_ledger_guard: Callable[[], Callable[[], bool]]
    next_evaluation: Callable[[], tuple[str, int]]
    on_reservation_blocked: Callable[[frozenset[str]], None] | None = None


@dataclass(frozen=True, slots=True)
class MarginCashMethod:
    """Identify both the operator's classification and its physical revision."""

    public_id: str
    revision_id: int


async def current_margin_cash_method(
    repository: SQLAlchemyRepository, wallet: str
) -> MarginCashMethod | None:
    """Select the sole active Kraken Spot method without reading private key data.

    Args:
        repository: Repository for the executor's own account.
        wallet: Wallet whose live classification is needed.

    Returns:
        The exact active margin revision, or None for any other method.
    """
    model = PortfolioReconciliationMethodConfig
    query = select(model.public_id, model.id, model.method).where(
        model.wallet_public_id == wallet,
        model.exchange == "kraken",
        model.mode == "live",
        where_current_revision(model.known_to),
    )
    async with repository.session() as session:
        row = (await session.execute(query)).one_or_none()
    if row is None or row.method != "margin_ledger_replay":
        return None
    return MarginCashMethod(row.public_id, row.id)


async def margin_cash_key_current(
    repository: SQLAlchemyRepository, credential: CredentialVersion
) -> bool:
    """Compare the active key revision before the normal ledger pass.

    A failed balance capture must not disable ledger ingestion, but a revoked
    credential must not initiate a new read just because the executor still
    has that credential loaded.

    Args:
        repository: Storage for the executor's wallet.
        credential: Actual key revision loaded before the account poll.

    Returns:
        Whether the current key identity and timestamp still match.
    """
    key = WalletCredential
    query = select(key.public_id, key.timestamp, key.credential_type).where(
        key.wallet_public_id == credential.wallet_public_id,
        key.exchange == "kraken",
        where_current_revision(key.known_to),
    )
    async with repository.session() as session:
        active = (await session.execute(query)).one_or_none()
    return (
        credential.exchange == "kraken"
        and active
        == (
            credential.public_id,
            credential.timestamp,
            "api_key_secret",
        )
        and credential.credential_type == "api_key_secret"
    )


@dataclass(slots=True)
class MarginCashCycle:
    """Bind the observer's append callback and refusal cleanup to one poll."""

    repository: SQLAlchemyRepository
    identity: MarginCaptureIdentity
    method: MarginCashMethod
    account_started_at: datetime
    clock: Callable[[], datetime]
    _candidate: str | None = field(init=False, default=None)

    async def append(self, session: AsyncSession, pending: PendingMarginRead) -> bool:
        """Insert at most one original candidate inside the observer's wallet fence.

        Args:
            session: Caller-owned transaction after checking the execution tip.
            pending: Raw native replies with the current observation binding.

        Returns:
            True only for a new candidate belonging to the original poll.
        """
        binding = pending.binding
        if (
            self._candidate is not None
            or binding.identity != self.identity
            or binding.method_config_revision_id != self.method.revision_id
            or binding.method_config_public_id != self.method.public_id
            or not self.account_started_at
            <= pending.capture.started_at
            <= self.account_started_at + timedelta(seconds=60)
        ):
            return False
        key = self.identity.credential
        scope = MarginCashPendingScope(
            wallet_public_id=self.identity.wallet_public_id,
            method_config_public_id=self.method.public_id,
            method_config_revision_id=self.method.revision_id,
            account_scope=pending.capture.scope.account_id,
            credential_public_id=key.public_id,
            credential_timestamp=key.timestamp,
        )
        attempt = MarginCashCaptureAttempt(
            capture_public_id=pending.public_id,
            venue_account_state_id=self.identity.state_id,
            venue_account_state_public_id=binding.state_public_id,
            venue_account_observation_id=binding.observation_id,
            authoritative_until=binding.authoritative_until,
        )
        capture = prepare_pending_margin_cash_capture(pending.capture, scope, attempt)
        refusal = pending.capture.quiet_refusal()
        if refusal is not None and (
            len(json.dumps(capture.raw_evidence, separators=(",", ":")))
            > _MAX_REFUSED_CAPTURE_BYTES
        ):
            return False
        if not await append_margin_cash_pending(session, capture):
            return False
        if refusal is None:
            self._candidate = pending.public_id
        else:
            await record_margin_cash_pending_disposition(
                session,
                self.identity.wallet_public_id,
                MarginCashPendingDisposition(pending.public_id, "refused", refusal, self.clock()),
            )
        return True

    def owns(self, pending: PendingMarginRead) -> bool:
        """Limit settlement to the candidate whose insert this cycle observed.

        Args:
            pending: Reading returned by the observer after the ledger pass.

        Returns:
            True only for this cycle's own successful insert.
        """
        return self._candidate == pending.public_id and pending.binding.identity == self.identity

    async def _refuse(self, session: AsyncSession, reason: str, now: datetime) -> None:
        """Leave commits, rollbacks and decisions already made by the writer alone."""
        if self._candidate is None:
            return
        if await session.get(PortfolioMarginCashPendingDisposition, self._candidate) is not None:
            return
        capture = await load_margin_cash_pending(session, self._candidate)
        if capture is None or now > capture.authoritative_until:
            return
        await record_margin_cash_pending_disposition(
            session,
            self.identity.wallet_public_id,
            MarginCashPendingDisposition(self._candidate, "refused", reason, now),
        )

    async def finish(self, reason: str) -> None:
        """Close unused evidence and expire a bounded number of abandoned attempts.

        This runs even if the observer was cancelled during a settlement wait.
        A failure here can leave an inert candidate but can never publish one.

        Args:
            reason: Internal refusal code for an unused candidate of this cycle.
        """
        wallet = self.identity.wallet_public_id
        try:
            async with asyncio.timeout(1), self.repository.live_wallet_writer(wallet) as session:
                now = self.clock()
                await self._refuse(session, reason, now)
                expired = await list_expired_margin_cash_pending(session, wallet, now=now, limit=8)
                for capture in expired:
                    await record_margin_cash_pending_disposition(
                        session,
                        wallet,
                        MarginCashPendingDisposition(
                            capture.public_id, "expired", "capture_expired", now
                        ),
                    )
                await session.commit()
        except Exception as exc:
            logger.warning("Kraken cash disposition failed ({})", type(exc).__name__)
