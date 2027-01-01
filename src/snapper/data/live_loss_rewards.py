"""Verify unconfirmed staking credits against immutable native Spot postings."""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime

from sqlalchemy import JSON
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import case
from sqlalchemy import cast
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import type_coerce
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.kraken_spot_assets import normalize_kraken_spot_asset
from snapper.core.live_loss_risk import is_staking_reward
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import NATIVE_FORMAT
from snapper.data.venue_ledger_store import native_ledger_scope


def _postings(wallet_id: str, ids: list[str], dialect: str) -> Select[VenueLedgerEntry, object]:
    """Read only matching postings and their small scope objects on the order path."""
    entry, receipt = VenueLedgerEntry, VenueLedgerWindowObservation
    raw = receipt.pages_json
    document = (
        cast(case((func.pg_input_is_valid(raw, "jsonb"), raw)), JSONB)
        if dialect == "postgresql"
        else type_coerce(case((func.json_valid(raw), raw)), JSON)
    )
    return (
        select(entry, document["scope"])
        .join(
            receipt,
            and_(
                receipt.observation_id == entry.observation_id,
                receipt.wallet_public_id == entry.wallet_public_id,
                receipt.exchange == entry.exchange,
                receipt.mode == entry.mode,
            ),
        )
        .where(
            entry.wallet_public_id == wallet_id,
            entry.exchange == "kraken",
            entry.mode == "live",
            entry.venue_ledger_id.in_(ids),
            document["format"].as_string() == NATIVE_FORMAT,
        )
    )


def _matches(row: LiveLossFunding, entry: VenueLedgerEntry, scope: object) -> bool:
    """Check account identity and the exact ledger fields retained by both readers."""
    if not isinstance(scope, dict) or not entry.refid.strip():
        return False
    try:
        account = native_ledger_scope(scope).account_id
        when = datetime.fromtimestamp(float(entry.ledger_time_text), UTC)
    except ValueError, OverflowError, OSError:
        return False
    return (
        account == row.account_id
        and when == row.ledger_time
        and normalize_kraken_spot_asset(entry.asset) == row.asset
        and entry.ledger_type == row.entry_type
        and entry.subtype == row.subtype
        and entry.amount_text == row.amount
        and entry.fee_text == row.fee
        and is_staking_reward(
            entry.ledger_type, entry.subtype, entry.aclass, entry.amount_text, entry.fee_text
        )
    )


async def evidenced_rewards(
    session: AsyncSession, anchor: LiveLossAnchor, pending: Sequence[LiveLossFunding]
) -> frozenset[str]:
    """Require independent native confirmation of each pending reward.

    Args:
        session: Current transaction.
        anchor: Wallet and Kraken account whose exposure is being guarded.
        pending: All unconfirmed funding on the account.

    Returns:
        Only ledger IDs backed by matching postings on this wallet and account.
    """
    candidates = {
        row.ledger_id: row
        for row in pending
        if row.entry_type == "staking" and not row.subtype and row.wallet_id == anchor.wallet_id
    }
    if not candidates:
        return frozenset()
    query = _postings(anchor.wallet_id, list(candidates), session.get_bind().dialect.name)
    return frozenset(
        entry.venue_ledger_id
        for entry, scope in await session.execute(query)
        if _matches(candidates[entry.venue_ledger_id], entry, scope)
    )
