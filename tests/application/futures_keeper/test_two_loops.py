"""Let two loops trade for the same wallet at the same time, on SQLite and PostgreSQL.

Two containers can run for a moment during a deploy. The database decides which of them may
open a position. The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch
database at the current migration head.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy.engine import make_url

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import TradeSideEnum
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import FuturesKeeperRequest
from snapper.data.repository import SQLAlchemyRepository
from tests.application.futures_keeper.fakes import CREDENTIAL
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import IDENTITY_PROOF
from tests.application.futures_keeper.fakes import LOADED
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import NATIVE_ACCOUNT
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import ProvenTables
from tests.application.futures_keeper.fakes import at

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)


class _Tables(ProvenTables):
    """The real tables, and a strategy that has wanted a long position since 09:02."""

    async def read_wish(self, target: KeeperTarget, now: datetime) -> KeeperWish | None:
        """Return the same wish for ever."""
        return KeeperWish(TradeSideEnum.BUY, at("9:02"), "a long position")


class _Kraken(FakeKraken):
    """One Kraken for both loops. It accepts only opening orders that are in the database."""

    def __init__(self, repository: SQLAlchemyRepository, scope: KeeperScope) -> None:
        """Remember where the records are."""
        super().__init__(FakeTables(), FakeClock())
        self.repository, self.scope = repository, scope

    async def send(
        self, record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Read the records, let the other loop go on, and execute the order."""
        self.tables.records = (await load_records(self.repository, "live"))[self.scope]
        await asyncio.sleep(0)
        return await super().send(record, expires_at=expires_at)


@dataclass(slots=True)
class _World:
    """Two loops with a connection of their own each, and one Kraken."""

    first: FuturesTargetKeeper
    second: FuturesTargetKeeper
    settings: tuple[FakeSettings, FakeSettings]
    kraken: _Kraken

    async def passes(self, *moments: str) -> None:
        """Let both loops make a pass at the same time, at each of these moments."""
        for moment in moments:
            self.kraken.clock.move_to(moment)
            await asyncio.gather(self.first.make_pass(), self.second.make_pass())

    async def rounds(self) -> tuple[KeeperRound, ...]:
        """Return what the database knows."""
        records = await load_records(self.kraken.repository, "live")
        return read_rounds(records.get(self.kraken.scope, []))

    def openings(self) -> list[KeeperRecord]:
        """Return the opening orders that arrived at Kraken."""
        return [record for record in self.kraken.sent if record.order.purpose == "open"]


@pytest.fixture(params=["sqlite", _POSTGRESQL])
async def world(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[_World]:
    """Provide both loops on an empty SQLite file, or on the PostgreSQL scratch database."""
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{(tmp_path / 'loops.db').as_posix()}"
    else:
        parsed = make_url(_PG_URL).set(drivername="postgresql+asyncpg")
        assert (parsed.database or "").endswith(("_witness", "_scratch"))
        url = parsed.render_as_string(hide_password=False)
    repositories = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    if request.param == "sqlite":
        await repositories[0].create_all()
    wallet = str(uuid7())
    settings = FakeSettings(), FakeSettings()
    for service in settings:
        service.values |= {
            LIVE_TRADING_MODE: "enabled",
            FUTURES_KEEPER_SWITCH: "on",
            FUTURES_KEEPER_TARGETS: {ETH: TARGET},
        }
    kraken = _Kraken(repositories[0], KeeperScope(wallet, "live", ETH))
    first, second = (
        FuturesTargetKeeper(
            _Tables(repository, service), kraken, wallet, kraken.clock, credential=LOADED
        )
        for repository, service in zip(repositories, settings, strict=True)
    )
    try:
        yield _World(first, second, settings, kraken)
    finally:
        async with repositories[0].session() as session:
            await session.execute(
                delete(FuturesKeeperRequest).where(FuturesKeeperRequest.wallet_public_id == wallet)
            )
            await session.execute(
                delete(FuturesKeeperRecord).where(FuturesKeeperRecord.wallet_public_id == wallet)
            )
            await session.commit()
        for repository in repositories:
            await repository.engine.dispose()


async def test_two_loops_hold_one_position(world: _World) -> None:
    """Open once, although two loops want the same at the same time.

    Given: Two loops with the same settings.
    When: Both go through the day side by side.
    Then: Kraken gets one opening order. In the evening nothing is left, and the records
        know one round with its result.
    """
    await world.passes("9:03", "9:04", "9:05")
    assert len(world.openings()) == 1
    assert world.kraken.sizes[ETH] == world.openings()[0].size
    await world.passes("15:00", "15:01", "15:02", "15:03", "15:04")
    assert len(world.openings()) == 1
    assert world.kraken.sizes[ETH] == NOTHING
    [item] = await world.rounds()
    assert item.finished_at is not None


@pytest.mark.parametrize("attempt", range(5))
async def test_different_wishes_never_open_two_positions(world: _World, attempt: int) -> None:
    """Open at most one position when a durable manual open competes with the strategy.

    Given: Two loops running against the same wallet while both the strategy and a
        queued durable manual open request exist.
    When: Both loops run side by side through the day.
    Then: Strategy priority refuses the competing manual open, at most one opening
        order leaves, never two positions are held, and nothing is left in the evening.
    """
    assert attempt >= 0
    wallet = world.kraken.scope.wallet_public_id
    binding = KeeperAccountBinding(
        wallet_public_id=wallet,
        native_account_id=NATIVE_ACCOUNT,
        environment="production",
        credential_public_id=CREDENTIAL,
        credential_timestamp=MIDNIGHT - timedelta(hours=1),
        identity_proof_public_id=IDENTITY_PROOF,
        identity_proof_digest="a" * 64,
    )
    tables = KeeperTables(world.kraken.repository, world.settings[1])
    await tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=TradeSideEnum.BUY,
            size=Decimal("0.001"),
            reference_price=PRICE,
            reference_price_at=at("9:03"),
            idempotency_key=f"two-loops-{attempt}-{uuid7()}",
        ),
        now=at("9:03"),
    )
    held = []
    for moment in ("9:03:01", "9:03:20", "9:04:10", "9:05", "10:04", "10:05", "10:06", "15:00"):
        await world.passes(moment)
        held.append(world.kraken.sizes[ETH])
    await world.passes("15:01", "15:02", "15:03", "15:04")
    assert len(world.openings()) <= 1
    assert max(held) == max((record.size for record in world.openings()), default=NOTHING)
    assert world.kraken.sizes[ETH] == NOTHING
    assert all(item.is_over for item in await world.rounds())
