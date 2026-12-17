"""The central live CREATE admission: its rule and its repository writers."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import func
from sqlalchemy import select

from snapper.core.live_wallet_risk import WalletEvidence
from snapper.data.live_wallet_inventory import command_wallet_terms
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_admission import admit_live_create
from snapper.data.order_resolution_admission import is_live_create
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a migrated-schema SQLite repository."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'admission.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def compensation(cid: str, side: str, *, reduce_only: bool) -> TradeCommandInsertRow:
    """Build a live guard-scanner compensation order."""
    row = command_row(cid, "created")
    row["side"] = side
    row["reduce_only"] = reduce_only
    row["idempotency_key"] = f"paired:{cid}"
    return row


async def counts(repository: SQLAlchemyRepository) -> tuple[int, int]:
    """Return the number of command rows and guard rows."""
    async with repository.session() as session:
        commands = await session.scalar(select(func.count()).select_from(TradeCommand))
        guards = await session.scalar(select(func.count()).select_from(OrderResolutionGuard))
    return int(commands or 0), int(guards or 0)


def test_only_live_wallet_creates_need_admission() -> None:
    """Paper orders, cancels and wallet-less rows bypass admission.

    Given: a live submit, a paper submit, a live cancel and a wallet-less submit,
    When: each is classified,
    Then: only the live wallet submit needs admission.
    """
    live = command_row("cid-1", "created")
    paper = command_row("cid-2", "created")
    paper["mode"] = "paper"
    cancel = command_row("cid-3", "created")
    cancel["command_type"] = "cancel"
    walletless = command_row("cid-4", "created")
    walletless["wallet_public_id"] = ""

    assert [is_live_create(row) for row in (live, paper, cancel, walletless)] == [
        True,
        False,
        False,
        False,
    ]


@pytest.mark.parametrize(
    ("first_wallet", "next_wallet"),
    [
        (WALLET.upper(), WALLET),
        (WALLET, WALLET.upper()),
        (WALLET.replace("-", ""), WALLET),
        (WALLET, WALLET.replace("-", "")),
    ],
)
async def test_live_creates_share_one_guard_across_wallet_spellings(
    repository: SQLAlchemyRepository, first_wallet: str, next_wallet: str
) -> None:
    """Keep the original command spelling while enforcing one wallet scope.

    Given: a live submit committed under one spelling of a wallet UUID.
    When: another live create uses a different spelling of that UUID.
    Then: its unresolved predecessor blocks it without changing either input.
    """
    first = command_row("cid-1", "created")
    first["wallet_public_id"] = first_wallet
    second = command_row("cid-2", "created")
    second["command_type"] = "create"
    second["wallet_public_id"] = next_wallet
    originals = first.copy(), second.copy()

    await repository.insert_trade_command(first)
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_trade_command(second)

    assert (first, second) == originals
    assert await counts(repository) == (1, 1)
    async with repository.session() as session:
        assert await session.scalar(select(TradeCommand.wallet_public_id)) == first_wallet
        assert await session.scalar(select(OrderResolutionGuard.wallet_public_id)) == WALLET


async def test_covered_exit_reads_the_canonical_wallet_reservation(
    repository: SQLAlchemyRepository,
) -> None:
    """Use the same wallet for the guard and the proof of a covered exit.

    Given: an unresolved buy and a canonical reservation backed by one BTC.
    When: a sell for that BTC uses the uppercase wallet UUID.
    Then: admission finds the reservation and records both guards in one scope.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    sell = command_row("cid-2", "created")
    sell["side"] = "sell"
    sell["wallet_public_id"] = WALLET.upper()
    async with repository.session() as session:
        session.add(
            LiveWalletObservation(
                wallet_id=WALLET,
                observed_at=datetime.now(UTC),
                account_id="account",
                evidence=WalletEvidence({"BTC": Decimal(1)}, {}).document(),
                spent=False,
            )
        )
        session.add(
            LiveWalletReservation(
                wallet_id=WALLET,
                client_id=sell["client_order_id"],
                intent=command_wallet_terms(sell).document(),
                upper_eur="1",
            )
        )
        await session.commit()

    await repository.insert_trade_command(sell)

    assert sell["wallet_public_id"] == WALLET.upper()
    async with repository.session() as session:
        wallets = await session.scalars(select(OrderResolutionGuard.wallet_public_id))
        assert list(wallets) == [WALLET, WALLET]


@pytest.mark.parametrize("sibling", ["released", "disputed", "active_dispute", "settled"])
@pytest.mark.parametrize("held", ["1.5", "2"])
async def test_covered_exit_counts_each_sibling_in_full_once(
    repository: SQLAlchemyRepository, sibling: str, held: str
) -> None:
    """Keep admission and the final wallet send in agreement on contested inventory.

    Given: A guard is open and a second one-BTC sale still claims its sent quantity.
    When: A new one-BTC sale competes for the same wallet inventory.
    Then: Two BTC cover both claims exactly, while one and a half force a refusal
        without committing the candidate command or its guard.
    """
    await repository.insert_trade_command(command_row("cid-open", "created"))
    sell = command_row("cid-new", "created")
    sell["side"] = "sell"
    async with repository.session() as session:
        store = LiveWalletStore(session, WALLET)
        for cid in ("cid-old", "cid-new"):
            session.add(
                LiveWalletReservation(
                    wallet_id=WALLET,
                    client_id=cid,
                    intent=command_wallet_terms(sell).document(),
                    upper_eur="1",
                )
            )
        await session.flush()
        store.record_fact(
            "cid-old",
            "started",
            {"account_id": "account", "quantity": "1", "deadline": datetime.now(UTC).isoformat()},
        )
        disputed = sibling in ("disputed", "active_dispute")
        store.record_fact("cid-old", "terminal", {"filled": "2" if disputed else "0.4"})
        if sibling == "settled":
            store.record_fact("cid-old", "settled")
        elif sibling != "active_dispute":
            store.record_fact("cid-old", "closed", {"basis": "operator"})
        session.add(
            LiveWalletObservation(
                wallet_id=WALLET,
                observed_at=datetime.now(UTC),
                account_id="account",
                evidence=WalletEvidence({"BTC": Decimal(held)}, {}).document(),
                spent=False,
            )
        )
        await session.commit()

    if held == "2":
        await repository.insert_trade_command(sell)
        assert await counts(repository) == (2, 2)
    else:
        with pytest.raises(OrderResolutionRefusalError, match=REFUSAL_CODE):
            await repository.insert_trade_command(sell)
        assert await counts(repository) == (1, 1)


async def test_paired_retry_keeps_the_first_guard_and_command(
    repository: SQLAlchemyRepository,
) -> None:
    """Recognize a paired retry even when admission sees its own open guard.

    Given: a live compensation command already owns an active idempotency key.
    When: a retry uses a fresh client ID and another spelling of the wallet.
    Then: the writer returns no new ID and preserves the original command and guard.
    """
    first = compensation("cid-1", "buy", reduce_only=False)
    original_id = await repository.insert_paired_compensation_command(first)
    assert original_id is not None
    retry = compensation("cid-2", "buy", reduce_only=False)
    retry["wallet_public_id"] = WALLET.upper()
    retry["idempotency_key"] = first["idempotency_key"]

    assert await repository.insert_paired_compensation_command(retry) is None

    assert await counts(repository) == (1, 1)
    async with repository.session() as session:
        assert await session.scalar(select(TradeCommand.public_id)) == original_id
        assert await session.scalar(select(OrderResolutionGuard.client_order_id)) == "cid-1"


async def test_unbooked_scope_refuses_any_unproven_order(
    repository: SQLAlchemyRepository,
) -> None:
    """A scope with an unresolved order requires wallet evidence.

    Given: one unresolved live buy and no trade projection checkpoint,
    When: a live sell is admitted,
    Then: it is refused, because no wallet inventory proves that the sale is covered.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    sell = command_row("cid-2", "created")
    sell["side"] = "sell"

    with pytest.raises(OrderResolutionRefusalError) as refused:
        await repository.insert_trade_command(sell)

    assert refused.value.refusal_reason == REFUSAL_CODE
    assert "no fully covered exit" in refused.value.detail
    assert await counts(repository) == (1, 1)


async def test_paired_compensation_requires_wallet_proof(
    repository: SQLAlchemyRepository,
) -> None:
    """A guard-scanner compensation is admitted only when it is a proven reduction.

    Given: a booked long of 1.0 and an unresolved live buy,
    When: an unrestricted buy and then a reduce-only sell compensation are inserted,
    Then: neither the checkpoint nor the reduce-only flag suffices without wallet proof.
    """
    await repository.upsert_checkpoint(checkpoint_row(position=1.0))
    await repository.insert_trade_command(command_row("cid-1", "created"))

    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_paired_compensation_command(
            compensation("cid-2", "buy", reduce_only=False)
        )
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_paired_compensation_command(
            compensation("cid-3", "sell", reduce_only=True)
        )

    assert await counts(repository) == (1, 1)


async def test_paper_row_stages_no_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """Admission stages nothing for a paper order.

    Given: a paper submit,
    When: it is admitted in a session,
    Then: no guard is staged.
    """
    paper = command_row("cid-1", "created")
    paper["mode"] = "paper"
    async with repository.session() as session:
        assert await admit_live_create(session, paper) is None
        assert list(session.new) == []


async def test_cash_inventory_does_not_authorize_a_futures_exit(
    repository: SQLAlchemyRepository,
) -> None:
    """A reduce-only flag outside the supported venue is insufficient evidence.

    Given: an unresolved futures order and no verified derivative exposure.
    When: a second command requests an ostensibly reducing sale.
    Then: only the original command and its guard remain.
    """
    first = command_row("cid-1", "created")
    first["exchange"] = "kraken_futures"
    first["instrument"] = "PF_XBTUSD"
    first["shard_key"] = "kraken_futures.PF_XBTUSD.live.waaaaaaaaaaaa"
    second = first.copy()
    second["client_order_id"] = "cid-2"
    second["venue_client_id"] = "cid-2"
    second["side"] = "sell"
    second["reduce_only"] = True
    await repository.insert_trade_command(first)
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_trade_command(second)
    assert await counts(repository) == (1, 1)
