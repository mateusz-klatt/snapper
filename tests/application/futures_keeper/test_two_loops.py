"""Let two loops trade for the same wallet at the same time, on SQLite and PostgreSQL.

Two containers can run for a moment during a deploy. The database decides which of them may
open a position. The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch
database at the current migration head.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy.engine import make_url

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_sweep import stop_live_trading
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.models import FuturesKeeperLossUnknown
from snapper.data.models import FuturesKeeperRecord
from snapper.data.repository import SQLAlchemyRepository
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.helpers.live_halt import OWNER_ACTOR

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)


class _Tables(KeeperTables):
    """The real tables, and a strategy that has wanted a long position since 09:02."""

    async def read_account_digest(self) -> str | None:
        """Both loops use the same synthetic verified account binding."""
        return ACCOUNT_DIGEST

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
        self, record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Read the records, let the other loop go on, and execute the order."""
        self.tables.records = (await load_records(self.repository, "live"))[self.scope]
        await asyncio.sleep(0)
        return await super().send(record)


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
        FuturesTargetKeeper(_Tables(repository, service), kraken, wallet, kraken.clock)
        for repository, service in zip(repositories, settings, strict=True)
    )
    try:
        yield _World(first, second, settings, kraken)
    finally:
        async with repositories[0].session() as session:
            for model in (FuturesKeeperRecord, FuturesKeeperLossUnknown):
                await session.execute(delete(model).where(model.wallet_public_id == wallet))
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


@pytest.mark.parametrize("world", ["sqlite"], indirect=True)
async def test_stop_does_not_lose_dispatched_keeper_opening(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recover a delayed fill from the original opening after committing a real stop.

    Given: The simulated venue has taken an opening with a committed SENT record.
    When: STOP commits before that order fills and the venue drops the reply.
    Then: The second keeper reads the unresolved opening's fill, sends one matching
        reduction and reaches flat with the same STOP latch.
    """
    dispatched: asyncio.Future[KeeperRecord] = asyncio.get_running_loop().create_future()
    finish_at_venue = asyncio.Event()
    send = world.kraken.send

    async def delayed_send(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Hold execution at the simulated venue after dispatch of an opening."""
        if record.order.purpose == "open" and not dispatched.done():
            dispatched.set_result(record)
            await finish_at_venue.wait()
        return await send(record, evidence=evidence)

    monkeypatch.setattr(world.kraken, "send", delayed_send)
    world.kraken.problem = NO_REPLY
    world.kraken.clock.move_to("9:03")
    repository = world.kraken.repository
    async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
        tasks.create_task(world.first.make_pass())
        arrived = await dispatched
        [sent] = (await load_records(repository, "live"))[world.kraken.scope]
        assert sent == arrived and sent.event == SENT
        report = await stop_live_trading(repository, "Keeper opening in flight", OWNER_ACTOR)
        assert report.state.latched
        async with repository.session() as session:
            assert (await live_halt_status(session)).state == report.state
        [pending] = await world.rounds()
        assert pending.first == sent.order
        assert pending.openings[0].outcome is None
        assert pending.possible == sent.size
        assert world.kraken.sizes[ETH] == NOTHING
        finish_at_venue.set()

    assert world.kraken.sizes[ETH] == sent.size
    assert not world.kraken.forbidden
    world.kraken.problem = None
    world.kraken.clock.move_to("9:04")
    await world.second.make_pass()
    [owned] = await world.rounds()
    assert owned.first == sent.order
    assert owned.held == sent.size
    assert any(sent.order in orders for orders in world.kraken.asked)
    for moment in ("15:00", "15:01", "15:02", "15:03", "15:04"):
        world.kraken.clock.move_to(moment)
        await world.second.make_pass()
    [finished] = await world.rounds()
    assert finished.is_over and finished.possible == NOTHING
    [reduction] = finished.closings
    assert reduction.executed == sent.size and reduction.side == TradeSideEnum.SELL
    opening_send, closing_send = world.kraken.sent
    assert opening_send == sent
    assert closing_send.order == reduction.order and closing_send.event == SENT
    assert closing_send.size == owned.held and closing_send.side == reduction.side
    assert world.kraken.sizes[ETH] == NOTHING
    async with repository.session() as session:
        assert (await live_halt_status(session)).state == report.state


@pytest.mark.parametrize("account_mismatch", [False, True], ids=["unknown", "account"])
async def test_loss_flag_of_another_loop_stops_a_claimed_opening(
    world: _World, monkeypatch: pytest.MonkeyPatch, account_mismatch: bool
) -> None:
    """Hold a claimed opening back when another loop can't vouch for the loss any more.

    Given: A loop with a healthy look that has just claimed its opening.
    When: Another loop stores an unknown loss or a wrong account before the last check.
    Then: The order never leaves, and nobody can claim the next one. A loop that starts later
        clears the flag and opens once, but only after its own fresh look at the position.
    """
    wallet = world.kraken.scope.wallet_public_id
    other = _Tables(world.kraken.repository, world.settings[1])
    claim = _Tables.claim_live_opening

    async def claim_before_the_flag(tables: _Tables, record: KeeperRecord) -> bool:
        """Let the other loop store its flag right after this claim."""
        claimed = await claim(tables, record)
        await other.set_loss_unknown(
            wallet, "live", world.kraken.clock(), account_mismatch=account_mismatch
        )
        return claimed

    world.kraken.clock.move_to("9:03")
    with monkeypatch.context() as patched:
        patched.setattr(_Tables, "claim_live_opening", claim_before_the_flag)
        await world.first.make_pass()
    assert world.kraken.sent == []
    sent, expired = (await other.load("live"))[world.kraken.scope]
    assert (sent.event, expired.event) == (SENT, EXPIRED)
    assert not await other.claim_live_opening(replace(sent, order=replace(sent.order, attempt=2)))

    world.kraken.failures.add("read_position")
    world.kraken.clock.move_to("9:04")
    await world.second.make_pass()
    assert world.kraken.sent == []
    assert (await other.read_loss_state(wallet, "live")).blocks_openings

    world.kraken.failures.clear()
    world.kraken.clock.move_to("9:05")
    await world.second.make_pass()
    assert await other.read_loss_state(wallet, "live") == KeeperLossState(None)
    assert len(world.openings()) == 1


@pytest.mark.parametrize("account_mismatch", [False, True], ids=["unknown", "account"])
async def test_close_leaves_while_a_stored_loss_flag_blocks_openings(
    world: _World, monkeypatch: pytest.MonkeyPatch, account_mismatch: bool
) -> None:
    """Close on time although the stored loss guard refuses every opening.

    Given: An open position, and an unknown loss or a wrong account that another loop has stored.
    When: The time of the position is over.
    Then: Kraken gets the close while that flag still stands.
    """
    wallet = world.kraken.scope.wallet_public_id
    other = _Tables(world.kraken.repository, world.settings[1])
    world.kraken.clock.move_to("9:03")
    await world.first.make_pass()
    assert world.kraken.sizes[ETH] > NOTHING
    await other.set_loss_unknown(wallet, "live", at("14:59"), account_mismatch=account_mismatch)
    send = world.kraken.send
    blocked: list[bool] = []

    async def send_and_look(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Note whether openings are blocked at the moment when the order leaves."""
        blocked.append((await other.read_loss_state(wallet, "live")).blocks_openings)
        return await send(record, evidence=evidence)

    monkeypatch.setattr(world.kraken, "send", send_and_look)
    world.kraken.clock.move_to("15:00")
    await world.first.make_pass()
    assert blocked == [True]
    assert [record.order.purpose for record in world.kraken.sent] == ["open", "close"]
    assert world.kraken.sizes[ETH] == NOTHING


@pytest.mark.parametrize("attempt", range(5))
async def test_different_wishes_never_open_two_positions(world: _World, attempt: int) -> None:
    """Open at most one position, although the orders have different IDs.

    An operator asks for a test, and only one loop has read that already.

    Given: Two loops of which one follows the strategy and the other one the operator.
    When: Both want to open in the same moment, and then go on until everything is over.
    Then: At most one order arrives for each round, never two positions are held at once, and
        nothing is left in the evening.
    """
    assert attempt >= 0
    world.settings[1].values[FUTURES_KEEPER_REQUEST] = {
        "instrument": ETH,
        "mode": "live",
        "side": "buy",
        "size": "0.001",
        "asked_at": at("9:03").isoformat(),
        "asked_by": "somebody",
    }
    held = []
    for moment in ("9:03:01", "9:03:20", "9:04:10", "9:05", "10:04", "10:05", "10:06", "15:00"):
        await world.passes(moment)
        held.append(world.kraken.sizes[ETH])
    await world.passes("15:01", "15:02", "15:03", "15:04")
    assert len(world.openings()) <= 1
    assert max(held) == max((record.size for record in world.openings()), default=NOTHING)
    assert world.kraken.sizes[ETH] == NOTHING
    assert all(item.is_over for item in await world.rounds())
