"""Store deferred Kraken margin cash diagnostics outside the verdict history."""

from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import PortfolioMarginCashCaptureRefusal


@dataclass(frozen=True, slots=True)
class MarginCashCaptureRefusal:
    """A later poll's refusal scoped to the verdict that stayed authoritative."""

    wallet_public_id: str
    verdict_observation_id: int
    method_config_revision_id: int
    account_state_id: int
    evaluated_at: datetime
    reason: str


async def record_margin_cash_capture_refusal(
    session: AsyncSession, refusal: MarginCashCaptureRefusal
) -> None:
    """Retain the newest deferred refusal while the caller owns the wallet lock.

    Args:
        session: Reconciliation transaction holding the wallet write lock.
        refusal: Bounded diagnostic for a validated account poll and verdict.
    """
    existing = await session.get(PortfolioMarginCashCaptureRefusal, refusal.wallet_public_id)
    if existing is None:
        session.add(
            PortfolioMarginCashCaptureRefusal(
                wallet_public_id=refusal.wallet_public_id,
                verdict_observation_id=refusal.verdict_observation_id,
                method_config_revision_id=refusal.method_config_revision_id,
                account_state_id=refusal.account_state_id,
                evaluated_at=refusal.evaluated_at,
                reason=refusal.reason,
            )
        )
    elif refusal.account_state_id > existing.account_state_id:
        existing.verdict_observation_id = refusal.verdict_observation_id
        existing.method_config_revision_id = refusal.method_config_revision_id
        existing.account_state_id = refusal.account_state_id
        existing.evaluated_at = refusal.evaluated_at
        existing.reason = refusal.reason


async def load_margin_cash_capture_refusals(
    session: AsyncSession, wallet_public_ids: Collection[str]
) -> dict[str, MarginCashCaptureRefusal]:
    """Load diagnostics for wallets already in the caller's reconciliation scope.

    Args:
        session: Reconciliation read transaction.
        wallet_public_ids: Wallet identities already selected for the read.

    Returns:
        Current diagnostic rows keyed by wallet identity.
    """
    if not wallet_public_ids:
        return {}
    rows = await session.scalars(
        select(PortfolioMarginCashCaptureRefusal).where(
            PortfolioMarginCashCaptureRefusal.wallet_public_id.in_(wallet_public_ids)
        )
    )
    return {
        row.wallet_public_id: MarginCashCaptureRefusal(
            wallet_public_id=row.wallet_public_id,
            verdict_observation_id=row.verdict_observation_id,
            method_config_revision_id=row.method_config_revision_id,
            account_state_id=row.account_state_id,
            evaluated_at=row.evaluated_at,
            reason=row.reason,
        )
        for row in rows
    }
