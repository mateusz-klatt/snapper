"""Admission doubles for tests focused on separate order flow behavior."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from unittest.mock import MagicMock
from uuid import uuid7

from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Candle
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ActiveCandlePriceRow
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_loss import seed_loss_anchor


@asynccontextmanager
async def _admit(submission: TradeCommandSubmission) -> AsyncIterator[Guard]:
    """Provide an admitted command with its existing attribution."""
    yield Guard(submission, str(uuid7()))


def admitting_caps_enforcer() -> TradingCapsEnforcer:
    """Supply a passing guard when a test isolates another part of order flow.

    Returns:
        An enforcer double that yields an admitted submission.
    """
    return MagicMock(
        spec=TradingCapsEnforcer,
        guard=_admit,
        guard_service_principal=_admit,
    )


def live_halt_row(*, latched: bool) -> LiveHaltLatch:
    """Build the single open latch version that every live admission requires.

    Args:
        latched: Whether the row stops live trading.

    Returns:
        A complete unsaved latch version.
    """
    now = datetime.now(UTC)
    return LiveHaltLatch(
        scope="live",
        state="latched" if latched else "released",
        reason="fixture",
        actor_kind="system",
        actor="fixture",
        episode_id=str(uuid7()) if latched else None,
        latched_at=now if latched else None,
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=now,
    )


def sell_limit_mark(close: float = 24_000.0) -> ActiveCandlePriceRow:
    """Supply the fresh mark needed by a sell-limit admission fixture.

    Args:
        close: EUR close below the default 25,000 EUR fixture limit.

    Returns:
        A one-minute candle price document at the current time.
    """
    now = datetime.now(UTC)
    return ActiveCandlePriceRow(
        candle_public_id="sell-limit-mark",
        instrument_public_id="sell-limit-instrument",
        close=close,
        open_at=now,
        timestamp=now,
    )


async def seed_strategy_wallet_exposure(
    repository: SQLAlchemyRepository, wallet_id: str, instrument_id: str
) -> None:
    """Give sizing fixtures a fresh synthetic EUR mark and empty Kraken account evidence."""
    now = datetime.now(UTC)
    stamp = {"timestamp": now, "session_id": str(uuid7()), "sequence_id": 1}
    async with repository.live_wallet_writer(wallet_id) as session:
        session.add(
            WalletCredential(
                wallet_public_id=wallet_id,
                exchange="kraken",
                credential_type="api_key_secret",
                encrypted_payload="sizing fixture",
                **stamp,
            )
        )
        session.add(
            Candle(
                instrument_public_id=instrument_id,
                timeframe="1m",
                open_at=now,
                open=1.0,
                high=1.0,
                low=1.0,
                close=1.0,
                volume=1.0,
                **stamp,
            )
        )
        admission_settings = {**LIVE_NOTIONAL_DEFAULTS, **LIVE_WALLET_DEFAULTS}
        session.add_all(
            Setting(key=key, value=value, category="risk", **stamp)
            for key, value in admission_settings.items()
        )
        await session.flush()
        store = await LiveWalletStore.open(session, wallet_id)
        store.record_snapshot(now, WalletSnapshot(now, ACCOUNT_A, WalletEvidence({}, {})))
        await session.commit()
    await seed_loss_anchor(repository, wallet_id)
