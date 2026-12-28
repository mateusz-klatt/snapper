"""Credential rotation must invalidate the inventory used to admit a covered exit."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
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
from snapper.data.repository import CredentialNotFoundError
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
    repository: SQLAlchemyRepository, wallet_id: str, sequence: int, *, exchange: str = "kraken"
) -> WalletCredentialRow:
    """Create a live wallet and register an opaque synthetic credential at the venue."""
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
        exchange=exchange,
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


@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_backdated_rotation_cannot_reopen_a_closed_credential(
    repository: SQLAlchemyRepository, exchange: str
) -> None:
    """An earlier request timestamp cannot authorize a second rotation of the same version.

    Given: The original credential was current at the earlier request time.
    When: A later request commits first and the earlier request attempts to rotate it.
    Then: The loser reports a missing credential and preserves both historical revisions.
    """
    original = await _credential(repository, WALLET, 1, exchange=exchange)
    earlier = original["timestamp"] + timedelta(seconds=1)
    later = earlier + timedelta(seconds=1)
    winner = await repository.rotate_wallet_credential(
        original["public_id"], "winner", None, SESSION, 2, later
    )
    with pytest.raises(CredentialNotFoundError):
        await repository.rotate_wallet_credential(
            original["public_id"], "stale", None, SESSION, 3, earlier
        )
    previous = await repository.get_active_credential(exchange, WALLET, earlier)
    current = await repository.get_active_credential(exchange, WALLET, winner["timestamp"])
    assert previous is not None and previous["public_id"] == original["public_id"]
    assert current is not None and current["public_id"] == winner["public_id"]


async def test_other_venue_rotation_preserves_kraken_inventory(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the spot inventory proof when the wallet rotates a different credential.

    Given: One wallet has a fresh Kraken spot snapshot and a separate futures credential.
    When: The futures credential is rotated.
    Then: The new credential takes effect and the spot snapshot remains usable.
    """
    spot = await _credential(repository, WALLET, 1)
    snapshot = await _observe(repository, spot, ACCOUNT_A)
    futures = await repository.create_wallet_credential(
        wallet_public_id=WALLET,
        exchange="kraken_futures",
        credential_type="api_key_secret",
        encrypted_payload="synthetic-futures",
        label=None,
        session_id=SESSION,
        sequence_id=2,
        timestamp=datetime.now(UTC),
        reconciliation_method="unclassified",
    )
    rotated = await repository.rotate_wallet_credential(
        credential_public_id=futures["public_id"],
        encrypted_payload="synthetic-rotated",
        label=None,
        session_id=SESSION,
        sequence_id=3,
        timestamp=datetime.now(UTC),
    )
    assert rotated["public_id"] != futures["public_id"]
    assert rotated["exchange"] == "kraken_futures"
    async with repository.session() as session:
        assert await WalletInventory(session, WALLET).fresh_snapshot() == snapshot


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
