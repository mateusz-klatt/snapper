"""The central live CREATE admission: its rule and its repository writers."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy import func
from sqlalchemy import select

from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_admission import admit_live_create
from snapper.data.order_resolution_admission import exposure_refusal
from snapper.data.order_resolution_admission import is_live_create
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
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


Case = tuple[list[tuple[str, float]], str, float, float, bool]


@pytest.mark.parametrize(
    ("case", "refused"),
    [
        (([], "buy", 1.0, 0.0, False), False),
        (([("buy", 1.0)], "buy", 1.0, 0.0, True), False),
        (([("buy", 1.0)], "buy", 1.0, 2.0, False), True),
        (([("buy", 1.0)], "sell", 1.0, 0.0, False), True),
        (([("buy", 1.0)], "buy", 1.0, -2.0, False), False),
        (([("buy", 1.0), ("sell", 1.0)], "sell", 1.0, 2.0, False), False),
        (([("sell", 1.5)], "sell", 1.0, 2.0, False), True),
    ],
)
def test_exposure_refusal_admits_only_proven_reductions(case: Case, refused: bool) -> None:
    """Only a reduce-only order or an opposing order inside the position is admitted.

    Given: the unresolved orders of a scope, an order and the booked position,
    When: the order is assessed,
    Then: it is refused exactly when it could add exposure.
    """
    pending, side, quantity, position, reduce_only = case
    refusal = exposure_refusal(pending, side, quantity, position, reduce_only=reduce_only)

    assert (refusal is not None) is refused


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


async def test_unbooked_scope_refuses_any_unproven_order(
    repository: SQLAlchemyRepository,
) -> None:
    """A scope with an unresolved order and no checkpoint has a zero position.

    Given: one unresolved live buy and no trade projection checkpoint,
    When: a live sell is admitted,
    Then: it is refused, because nothing is booked that it could reduce.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    sell = command_row("cid-2", "created")
    sell["side"] = "sell"

    with pytest.raises(OrderResolutionRefusalError) as refused:
        await repository.insert_trade_command(sell)

    assert refused.value.refusal_reason == REFUSAL_CODE
    assert "would add exposure" in refused.value.detail
    assert await counts(repository) == (1, 1)


async def test_paired_compensation_passes_central_admission(
    repository: SQLAlchemyRepository,
) -> None:
    """A guard-scanner compensation is admitted only when it is a proven reduction.

    Given: a booked long of 1.0 and an unresolved live buy,
    When: an unrestricted buy and then a reduce-only sell compensation are inserted,
    Then: the buy is refused and the reduce-only sell commits with its guard.
    """
    await repository.upsert_checkpoint(checkpoint_row(position=1.0))
    await repository.insert_trade_command(command_row("cid-1", "created"))

    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_paired_compensation_command(
            compensation("cid-2", "buy", reduce_only=False)
        )
    inserted = await repository.insert_paired_compensation_command(
        compensation("cid-3", "sell", reduce_only=True)
    )

    assert inserted is not None
    assert await counts(repository) == (2, 2)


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
