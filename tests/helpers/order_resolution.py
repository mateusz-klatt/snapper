"""Shared rows and seeding for order-resolution guard tests."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid4
from uuid import uuid7

from pytest import MonkeyPatch
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.data import repository as repository_module
from snapper.data.models import Order
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import BookedFillInsertRow
from snapper.data.repository_types import CheckpointUpsertRow
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import TradeCommandInsertRow

WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
SESSION = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
SHARD = "kraken.BTC-USD.live.aaaaaaaaaaaa"


def guard_row(cid: str = "cid-1", quantity: float = 1.0) -> OrderResolutionGuardInsertRow:
    """Build a guard row for one live Kraken order."""
    return {
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "client_order_id": cid,
        "instrument": "BTC-USD",
        "side": "buy",
        "quantity": quantity,
        "opened_at": NOW,
    }


def booked_row(cid: str, exec_key: str, quantity: float) -> BookedFillInsertRow:
    """Build a booked-fill row."""
    return {
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "client_order_id": cid,
        "exec_key": exec_key,
        "quantity": quantity,
        "shard_key": SHARD,
        "booked_at": NOW,
    }


def checkpoint_row(sequence: int = 1, position: float = 0.0) -> CheckpointUpsertRow:
    """Build a full-state checkpoint row."""
    return {
        "shard_key": SHARD,
        "position_qty": position,
        "entry_price": None,
        "position_opened_at": None,
        "cash": 1000.0,
        "peak_equity": 1000.0,
        "realized_pnl": 0.0,
        "turnover": 0.0,
        "last_venue_event_id": None,
        "last_venue_event_at": None,
        "open_command_ids": None,
        "seen_exec_ids": "[]",
        "checkpoint_at": NOW + timedelta(seconds=sequence),
        "session_id": SESSION,
        "sequence_id": sequence,
        "bus_time": NOW + timedelta(seconds=sequence),
        "wallet_public_id": WALLET,
    }


def command_row(cid: str, status: str) -> TradeCommandInsertRow:
    """Build a live strategy command row."""
    return {
        "command_type": "submit",
        "shard_key": SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "engine-buy",
        "client_order_id": cid,
        "venue_client_id": cid,
        "side": "buy",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "status": status,
        "created_at": NOW,
        "session_id": SESSION,
        "sequence_id": 1,
        "timestamp": NOW,
        "wallet_public_id": WALLET,
    }


def key(cid: str = "cid-1", generation: int = 0) -> GuardKey:
    """Return the guard key of one test order."""
    return GuardKey(WALLET, "kraken", cid, generation)


async def add_event(
    repository: SQLAlchemyRepository,
    event_type: str,
    cid: str = "cid-1",
    **values: datetime | float | str | None,
) -> None:
    """Record one durable venue event as the executor would."""
    defaults: dict[str, datetime | float | str | None] = {
        "public_id": str(uuid7()),
        "session_id": SESSION,
        "sequence_id": 1,
        "timestamp": NOW,
        "event_type": event_type,
        "shard_key": SHARD,
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "client_order_id": cid,
        "received_at": NOW,
    }
    if (
        event_type == "fill_observed"
        and "fill_price" not in values
        and ("fill_size" in values or "cum_fill_size" in values)
    ):
        defaults["fill_price"] = 100.0
    async with repository.session() as session:
        session.add(VenueEvent(**(defaults | values)))
        await session.commit()


async def seed_filled_order(
    session: AsyncSession,
    shard: tuple[str, str, str],
    signed_quantity: float,
    leverage: int | None = None,
) -> None:
    """Add one filled live Kraken order and its fill, which prove cash or margin financing.

    A checkpoint alone doesn't tell whether Kraken holds a long as cash or as
    margin, so the live admission refuses every order on such a position.

    Args:
        session: Session the caller commits.
        shard: Wallet, instrument ID and native symbol of the position.
        signed_quantity: Filled size, negative for a sale.
        leverage: Leverage of the order, None for cash.
    """
    wallet, instrument_id, symbol = shard
    cid = f"filled-{uuid4()}"
    side = "buy" if signed_quantity > 0 else "sell"
    stamp = {"session_id": SESSION, "sequence_id": 1, "timestamp": NOW}
    session.add_all(
        (
            Order(
                instrument_public_id=instrument_id,
                mode="live",
                wallet_public_id=wallet,
                client_order_id=cid,
                created_at=NOW,
                side=side,
                order_type="market",
                size=abs(signed_quantity),
                status="filled",
                leverage=leverage,
                **stamp,
            ),
            VenueEvent(
                event_type="fill_observed",
                shard_key=f"kraken.{symbol}.live",
                wallet_public_id=wallet,
                exchange="kraken",
                instrument=symbol,
                mode="live",
                client_order_id=cid,
                side=side,
                fill_price=1.0,
                fill_size=abs(signed_quantity),
                fee=0.0,
                exec_id=f"exec-{cid}",
                venue_timestamp=datetime.now(UTC),
                received_at=NOW,
                **stamp,
            ),
        )
    )


async def open_tracked(
    repository: SQLAlchemyRepository,
    guard: OrderResolutionGuard,
    row: OrderResolutionGuardInsertRow,
) -> None:
    """Commit a guard row as a command insert would, then mirror it."""
    await OrderResolutionStore(repository).open_guard(row)
    guard.track(row)


async def seed_trade_command(
    repository: SQLAlchemyRepository, row: TradeCommandInsertRow
) -> tuple[int, str]:
    """Seed an existing command row as fixture state, without a new-order admission.

    A fixture that models several commands already in the store describes
    state, not new orders, so it does not pass the live CREATE admission.

    Returns:
        The seeded row's id and public id, as ``insert_trade_command`` returns them.
    """
    async with repository.session() as session:
        command = TradeCommand(**row)
        session.add(command)
        await session.commit()
        await session.refresh(command)
        return command.id, command.public_id


def skip_resolution_admission(monkeypatch: MonkeyPatch) -> None:
    """Turn off the repository's order-resolution admission for one test.

    For suites that cover another layer, such as the wallet reservation, with
    several live orders on one scope; the admission itself is covered by
    ``tests/data/test_order_resolution_admission.py``.
    """

    async def admit(session: AsyncSession, row: TradeCommandInsertRow) -> None:
        """Admit every command without staging a guard."""
        del session, row

    monkeypatch.setattr(repository_module, "admit_live_create", admit)
