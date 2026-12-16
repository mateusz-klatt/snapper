"""Seed the sealed anchor and the fresh sample that live admission requires."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid7

from snapper.core.json_types import JsonObject
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossSample
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.kraken_account import ACCOUNT_A


def holdings_document(**quantities: str) -> JsonObject:
    """Describe holdings at one EUR per unit, as a stored sample does.

    Args:
        **quantities: Units by asset.

    Returns:
        The sample evidence.
    """
    holdings: JsonObject = {
        asset: {"quantity": units, "price_eur": "1", "value_eur": units, "stale": False}
        for asset, units in quantities.items()
    }
    return {"holdings": holdings, "unrealized_eur": "0", "margin_open": False}


def loss_sample(wallet_id: str, equity: str = "100", *, age: float = 0) -> LiveLossSample:
    """Build one valid sample of an account that holds only EUR.

    Args:
        wallet_id: Live wallet.
        equity: Equity both readings show.
        age: Seconds since the sample began.

    Returns:
        An unsaved sample that a later ledger read covers.
    """
    at = datetime.now(UTC) - timedelta(seconds=age)
    return LiveLossSample(
        public_id=str(uuid7()),
        wallet_id=wallet_id,
        account_id=ACCOUNT_A,
        requested_at=at,
        valid=True,
        kraken_eur=equity,
        own_eur=equity,
        equity_eur=equity,
        breach=False,
        exposure=False,
        ledger_through=at + timedelta(seconds=1),
        evidence=holdings_document(EUR=equity),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=at,
    )


def loss_anchor(sample: LiveLossSample) -> LiveLossAnchor:
    """Build the anchor that sealing a sample creates.

    Args:
        sample: Sealed sample.

    Returns:
        An unsaved open anchor.
    """
    assert sample.evidence is not None
    return LiveLossAnchor(
        anchor_id=str(uuid7()),
        wallet_id=sample.wallet_id,
        account_id=sample.account_id,
        kind="seal",
        equity_eur=sample.equity_eur,
        sample_id=sample.public_id,
        budget_started_at=sample.requested_at,
        ledger_through=sample.ledger_through,
        holdings=sample.evidence["holdings"],
        reason="fixture",
        actor_kind="owner",
        actor="fixture",
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=sample.requested_at,
    )


def loss_funding(
    wallet_id: str, amount: str = "20", *, asset: str = "EUR", age: float = 0
) -> LiveLossFunding:
    """Build one ledger entry that waits for an admin.

    Args:
        wallet_id: Live wallet.
        amount: Signed units.
        asset: Canonical asset.
        age: Seconds since the entry was detected.

    Returns:
        An unsaved pending entry.
    """
    at = datetime.now(UTC) - timedelta(seconds=age)
    return LiveLossFunding(
        wallet_id=wallet_id,
        account_id=ACCOUNT_A,
        ledger_id=f"L{uuid7().hex[-12:].upper()}",
        entry_type="deposit",
        subtype="",
        asset=asset,
        amount=amount,
        fee="0",
        ledger_time=at,
        detected_at=at,
        detected_eur=amount if asset == "EUR" else None,
        state="pending",
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=at,
    )


async def seed_loss_anchor(
    repository: SQLAlchemyRepository,
    wallet_id: str,
    equity: str = "100",
    *,
    age: float = 0,
    account_id: str = ACCOUNT_A,
) -> LiveLossAnchor:
    """Commit a sealed anchor with the sample it was sealed from.

    Args:
        repository: Isolated repository.
        wallet_id: Live wallet on the fixture's Kraken account.
        equity: Sealed equity.
        age: Seconds since the sample began.
        account_id: Account to which the budget belongs.

    Returns:
        The stored anchor.
    """
    sample = loss_sample(wallet_id, equity, age=age)
    sample.account_id = account_id
    anchor = loss_anchor(sample)
    async with repository.session() as session:
        session.add_all((sample, anchor))
        await session.commit()
    return anchor
