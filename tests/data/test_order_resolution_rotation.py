"""Credential rotation must invalidate the inventory used to admit a covered exit."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from snapper.config.credentials import CredentialVersion
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_inventory import WalletInventory
from snapper.data.live_wallet_inventory import command_wallet_terms
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import LiveWalletReservation
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import WalletCredentialRow
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import command_row

_OTHER_WALLET = "01975a8b-3c7d-7000-8000-cccccccccccc"


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated SQLite repository with the full schema."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path}/rotation.db")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def _credential(
    repository: SQLAlchemyRepository, wallet_id: str, sequence: int
) -> WalletCredentialRow:
    """Create a live wallet and register an opaque synthetic Kraken credential."""
    now = datetime.now(UTC)
    async with repository.session() as session:
        session.add(
            Wallet(
                public_id=wallet_id,
                label=f"wallet-{sequence}",
                is_paper=False,
                session_id=SESSION,
                sequence_id=sequence,
                timestamp=now,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
    return await repository.create_wallet_credential(
        wallet_public_id=wallet_id,
        exchange="kraken",
        credential_type="api_key_secret",
        encrypted_payload=f"synthetic-{sequence}",
        label=None,
        session_id=SESSION,
        sequence_id=sequence,
        timestamp=now,
        reconciliation_method="unclassified",
    )


async def _observe(
    repository: SQLAlchemyRepository, credential: WalletCredentialRow, account_id: str
) -> WalletSnapshot:
    """Record one BTC of inventory under the exact credential revision and wallet fence."""
    revision = CredentialVersion(
        credential["public_id"],
        credential["wallet_public_id"],
        credential["exchange"],
        credential["credential_type"],
        credential["timestamp"],
    )
    async with repository.live_wallet_writer(revision.wallet_public_id) as session:
        store = await LiveWalletStore.open(session, revision.wallet_public_id, credential=revision)
        now = datetime.now(UTC)
        snapshot = WalletSnapshot(now, account_id, WalletEvidence({"BTC": Decimal(1)}, {}))
        store.record_snapshot(now, snapshot)
        await session.commit()
        return snapshot


async def test_rotation_invalidates_only_the_rotated_wallet_exit_proof(
    repository: SQLAlchemyRepository,
) -> None:
    """Require fresh evidence from the current credential before admitting a covered sell.

    Given: an unresolved buy and a reserved sell covered by account A's fresh inventory.
    When: the wallet rotates to account B while another wallet has its own fresh inventory.
    Then: only B can restore the sell proof and the other wallet retains its snapshot.
    """
    original = await _credential(repository, WALLET, 1)
    other = await _credential(repository, _OTHER_WALLET, 2)
    previous = await _observe(repository, original, ACCOUNT_A)
    unaffected = await _observe(repository, other, "AA33 N84G WOW6 WQ7Z")
    await repository.insert_trade_command(command_row("cid-1", "created"))
    sell = command_row("cid-2", "created")
    sell["side"] = "sell"
    async with repository.live_wallet_writer(WALLET) as session:
        assert await WalletInventory(session, WALLET).fresh_snapshot() == previous
        session.add(
            LiveWalletReservation(
                wallet_id=WALLET,
                client_id=sell["client_order_id"],
                intent=command_wallet_terms(sell).document(),
                upper_eur="1",
            )
        )
        await session.commit()

    rotated = await repository.rotate_wallet_credential(
        credential_public_id=original["public_id"],
        encrypted_payload="synthetic-rotated",
        label=None,
        session_id=SESSION,
        sequence_id=3,
        timestamp=datetime.now(UTC),
    )

    with pytest.raises(ValueError, match="last wallet snapshot is missing or failed"):
        await repository.insert_trade_command(sell)
    with pytest.raises(WalletCredentialChangedError):
        await _observe(repository, original, ACCOUNT_A)
    async with repository.session() as session:
        assert await WalletInventory(session, WALLET).last_snapshot() is None
        assert await WalletInventory(session, _OTHER_WALLET).fresh_snapshot() == unaffected

    current = await _observe(repository, rotated, ACCOUNT_B)
    await repository.insert_trade_command(sell)
    async with repository.session() as session:
        assert await WalletInventory(session, WALLET).fresh_snapshot() == current
        assert await session.get(OrderResolutionGuard, (WALLET, "kraken", "cid-2", 0)) is not None
