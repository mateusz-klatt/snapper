"""Tests for the proven financing of live Kraken Spot positions (#1424).

The positions read reports ``cash`` or ``leverage`` only when the shard pool
replay in ``shard_pool_financing_state`` proves it; everything else is
``unknown``. These tests drive the real replay against an isolated SQLite
database.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import cast
from uuid import uuid7

import pytest

from snapper.data.models import Instrument
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.schemas.data import PositionData
from snapper.server.position_financing import financing_from_pool
from snapper.server.position_financing import with_position_financing

_PAIR = "BTC-EUR"


@dataclass(frozen=True)
class _Shard:
    """Isolated SQLite database with one live wallet and one Kraken Spot pair."""

    repository: SQLAlchemyRepository
    wallet_id: str
    instrument_id: str


def _clock() -> dict[str, str | int | datetime]:
    """Return fresh temporal metadata fields for seeded ORM rows."""
    return {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": datetime.now(UTC)}


def _command(wallet_id: str, client_order_id: str, side: str, leverage: int | None) -> TradeCommand:
    """Build a filled live Kraken TradeCommand that witnesses one fill's financing."""
    return TradeCommand(
        public_id=str(uuid7()),
        command_type="create",
        shard_key=f"kraken.{_PAIR}.live",
        wallet_public_id=wallet_id,
        exchange="kraken",
        instrument=_PAIR,
        mode="live",
        strategy_id="manual",
        client_order_id=client_order_id,
        venue_client_id=client_order_id,
        side=side,
        order_type="limit",
        quantity=0.1,
        price=100.0,
        leverage=leverage,
        reduce_only=leverage is not None and side == "sell",
        status="filled",
        origin="live",
        created_at=datetime.now(UTC),
        **_clock(),
    )


def _fill(wallet_id: str, client_order_id: str, side: str) -> VenueEvent:
    """Build a durable live Kraken fill of 0.1 BTC at 100 EUR without fees."""
    now = datetime.now(UTC)
    return VenueEvent(
        event_type="fill_observed",
        shard_key=f"kraken.{_PAIR}.live",
        wallet_public_id=wallet_id,
        command_public_id=None,
        exchange="kraken",
        instrument=_PAIR,
        mode="live",
        client_order_id=client_order_id,
        side=side,
        status="filled",
        fill_price=100.0,
        fill_size=0.1,
        fee=0.0,
        fee_asset="EUR",
        venue_timestamp=now,
        received_at=now,
        **_clock(),
    )


async def _trade(shard: _Shard, side: str, leverage: int | None) -> None:
    """Persist one witnessed fill, committing so venue event ids follow call order."""
    client_order_id = str(uuid7())
    async with shard.repository.session() as session:
        session.add(_command(shard.wallet_id, client_order_id, side, leverage))
        session.add(_fill(shard.wallet_id, client_order_id, side))
        await session.commit()


async def _project(shard: _Shard, quantity: float) -> None:
    """Persist the live position projection of the shard."""
    async with shard.repository.session() as session:
        session.add(
            Position(
                wallet_public_id=shard.wallet_id,
                instrument_public_id=shard.instrument_id,
                mode="live",
                quantity=quantity,
                realized_pnl=0.0,
                **_clock(),
            )
        )
        await session.commit()


def _payload(shard: _Shard, quantity: float, **overrides: str) -> PositionData:
    """Build the positions-read payload for the shard's live Kraken Spot position."""
    fields: dict[str, object] = {
        "public_id": str(uuid7()),
        "sequence_id": 1,
        "session_id": "rest",
        "timestamp": datetime.now(UTC),
        "instrument": _PAIR,
        "instrument_public_id": shard.instrument_id,
        "exchange": "kraken",
        "mode": "live",
        "quantity": quantity,
        "realized_pnl": 0.0,
        "wallet_public_id": shard.wallet_id,
    }
    fields.update(overrides)
    return PositionData.model_validate(fields)


async def _financing(shard: _Shard, quantity: float) -> str:
    """Return the financing a current positions read reports for the shard."""
    [item] = await with_position_financing(shard.repository, [_payload(shard, quantity)], True)
    return item.financing


@pytest.fixture
async def shard(tmp_path: Path) -> AsyncIterator[_Shard]:
    """Create a fresh SQLite database with one live wallet and the BTC-EUR Kraken pair."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'financing.db').as_posix()}")
    try:
        await repo.create_all()
        wallet_id, symbol_id, instrument_id = str(uuid7()), str(uuid7()), str(uuid7())
        async with repo.session() as session:
            session.add_all(
                (
                    Wallet(public_id=wallet_id, label="spot-wallet", is_paper=False, **_clock()),
                    Symbol(
                        public_id=symbol_id,
                        native_symbol=_PAIR,
                        base="BTC",
                        quote="EUR",
                        created_at=datetime.now(UTC),
                        **_clock(),
                    ),
                    Instrument(
                        public_id=instrument_id,
                        symbol_public_id=symbol_id,
                        exchange="kraken",
                        **_clock(),
                    ),
                )
            )
            await session.commit()
        yield _Shard(repo, wallet_id, instrument_id)
    finally:
        await repo.engine.dispose()


async def test_cash_purchase_reads_as_cash(shard: _Shard) -> None:
    """A plain Spot purchase without leverage is a cash holding.

    Given: One filled buy whose command carries no leverage.
    When: The current positions read resolves financing.
    Then: The long position reads ``cash``.
    """
    await _trade(shard, "buy", None)
    await _project(shard, 0.1)

    assert await _financing(shard, 0.1) == "cash"


async def test_leveraged_long_and_short_read_as_leverage(shard: _Shard) -> None:
    """Fills whose commands carry leverage form a margin pool.

    Given: A filled 2x leveraged buy, then the same shard after a leveraged
        sell flips it into a short.
    When: The current positions read resolves financing each time.
    Then: Both the long and the short read ``leverage``.
    """
    await _trade(shard, "buy", 2)

    assert await _financing(shard, 0.1) == "leverage"

    await _trade(shard, "sell", 2)
    await _trade(shard, "sell", 2)

    assert await _financing(shard, -0.1) == "leverage"


async def test_cash_holding_after_closed_margin_round_reads_as_cash(shard: _Shard) -> None:
    """A closed margin round does not leak its financing into a later cash holding.

    Given: A 2x leveraged buy closed by a 2x reduce-only sell, then a plain
        cash buy in the same instrument and wallet.
    When: The current positions read resolves financing.
    Then: The new holding reads ``cash``.
    """
    await _trade(shard, "buy", 2)
    await _trade(shard, "sell", 2)
    await _trade(shard, "buy", None)
    await _project(shard, 0.1)

    assert await _financing(shard, 0.1) == "cash"


async def test_unproven_pools_read_as_unknown(shard: _Shard) -> None:
    """Anything the replay does not prove stays unknown.

    Given: First a long projection without any durable fill, then a fill
        without a financing witness.
    When: The current positions read resolves financing.
    Then: Both read ``unknown``, never ``cash`` from the side alone.
    """
    await _project(shard, 0.1)

    assert await _financing(shard, 0.1) == "unknown"

    async with shard.repository.session() as session:
        session.add(_fill(shard.wallet_id, str(uuid7()), "buy"))
        await session.commit()

    assert await _financing(shard, 0.1) == "unknown"


async def test_only_current_live_kraken_spot_positions_are_resolved(shard: _Shard) -> None:
    """Other venues, paper, flat rows, missing identity, and history keep unknown.

    Given: A proven cash pool on the shard and payloads that are not a
        current, non-flat live Kraken Spot position with full identity.
    When: Financing is resolved.
    Then: Only the live Kraken Spot payload reads ``cash``; the rest read
        ``unknown``, and a point-in-time read returns its payloads unchanged
        without opening a session.
    """
    await _trade(shard, "buy", None)
    items = [
        _payload(shard, 0.1),
        _payload(shard, 0.1, exchange="kraken_futures"),
        _payload(shard, 0.1, mode="paper"),
        _payload(shard, 0.0),
        _payload(shard, 0.1, instrument_public_id=""),
        _payload(shard, 0.1, wallet_public_id=""),
    ]

    resolved = await with_position_financing(shard.repository, items, True)

    assert [item.financing for item in resolved] == ["cash"] + ["unknown"] * 5
    assert await with_position_financing(cast(Repository, object()), items, False) is items
    assert await with_position_financing(cast(Repository, object()), items[1:], True) == items[1:]


@pytest.mark.parametrize(
    ("pool_state", "pool_quantity", "position_quantity", "expected"),
    [
        ("spot", Decimal("0.1"), 0.1, "cash"),
        ("spot", Decimal("0.1"), -0.1, "unknown"),
        ("spot", Decimal("-0.1"), 0.1, "unknown"),
        ("margin", Decimal("0.1"), 0.1, "leverage"),
        ("margin", Decimal("-0.1"), -0.1, "leverage"),
        ("margin", Decimal("-0.1"), 0.1, "unknown"),
        ("margin", Decimal(0), 0.1, "unknown"),
        ("flat", Decimal(0), 0.1, "unknown"),
        ("unknown", Decimal(0), 0.1, "unknown"),
        ("conflict", Decimal(0), -0.1, "unknown"),
    ],
)
def test_financing_requires_pool_and_position_to_agree(
    pool_state: str,
    pool_quantity: Decimal,
    position_quantity: float,
    expected: str,
) -> None:
    """A pool proves financing only when it agrees with the displayed position.

    Given: A resolved pool state, its signed quantity, and the position quantity.
    When: The pool is mapped onto the position's financing.
    Then: Only an agreeing cash or margin pool yields ``cash`` or ``leverage``.
    """
    assert financing_from_pool(pool_state, pool_quantity, position_quantity) == expected
