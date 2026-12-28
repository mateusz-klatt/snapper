"""Exercise what a stop reports when the reads of its details fail."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Iterator
from datetime import datetime
from functools import partial
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.application.trade import live_halt_protection
from snapper.application.trade import live_halt_sweep
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.application.trade.live_halt_protection import read_halt_protection
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.live_halt_sweep import LiveHaltSweepReport
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import SQLAlchemyRepository
from tests.application.trade.test_live_halt import _client
from tests.application.trade.test_live_halt_sweep import _cancels
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


@pytest.fixture
def detail_log() -> Iterator[list[str]]:
    """Collect what the reads of the details write to the log."""
    lines: list[str] = []

    def collect(message: object) -> None:
        """Keep one line."""
        lines.append(str(message).rstrip())

    sink = logger.add(collect, format="{message}", filter=live_halt_protection.__name__)
    try:
        yield lines
    finally:
        logger.remove(sink)


async def _stopped(repository: SQLAlchemyRepository) -> tuple[str, datetime]:
    """Stop live trading and name the episode."""
    state = (await stop(repository)).state
    assert state.episode_id is not None and state.latched_at is not None
    return state.episode_id, state.latched_at


_NAMES = {
    "_venue_cancels": "venue cancels",
    "_command_cancels": "cancel commands",
    "_released_command_cancels": "cancel commands",
    "_open_positions": "open positions",
}


@pytest.mark.parametrize(
    ("read", "active"),
    [
        ("_venue_cancels", True),
        ("_command_cancels", True),
        ("_open_positions", True),
        ("_venue_cancels", False),
        ("_released_command_cancels", False),
    ],
)
async def test_one_failed_read_makes_the_details_incomplete(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    detail_log: list[str],
    read: str,
    active: bool,
) -> None:
    """Tell "Snapper couldn't look" from evidence that is there but unclear.

    Given: An active or a released stop whose details are completely known.
    When: One of the reads fails.
    Then: The details are marked as incomplete, and the log names the read and its step.
    """
    episode, latched_at = await _stopped(halt_repo)
    async with halt_repo.session() as session:
        look_up = partial(read_halt_protection, session, episode, latched_at, active=active)
        assert await look_up() == HaltProtection("known", (), () if active else None)

        monkeypatch.setattr(live_halt_protection, read, AsyncMock(side_effect=OSError))
        details = await look_up()

    assert isinstance(details, IncompleteHaltProtection)
    assert details.protective_cancels_state == "unknown"
    [line] = detail_log
    expected = f"Live halt detail unavailable: {_NAMES[read]} failed with OSError while reading, "
    assert line.startswith(expected)


@pytest.mark.parametrize(
    "works",
    [
        ("_venue_cancels", True),
        ("_venue_cancels", False),
        ("_command_cancels", True),
        ("_released_command_cancels", False),
    ],
)
@pytest.mark.parametrize(("pending", "unknown"), [(True, False), (False, True), (False, False)])
async def test_incomplete_details_keep_what_one_read_knows_of_a_cancel(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    works: tuple[str, bool],
    pending: bool,
    unknown: bool,
) -> None:
    """Tell an outcome that is known to be open from one that nobody could read.

    Given: An active or released stop, and only one of the two reads about its cancels works.
    When: That read shows a cancel that is pending, unknown, or none at all.
    Then: The details are incomplete, and say whether a cancel is known to be open.
    """
    episode, latched_at = await _stopped(halt_repo)
    for name in ("_venue_cancels", "_command_cancels", "_released_command_cancels"):
        monkeypatch.setattr(live_halt_protection, name, AsyncMock(side_effect=OSError))
    evidence = live_halt_protection._CancelEvidence({}, set(), pending, unknown)
    monkeypatch.setattr(live_halt_protection, works[0], AsyncMock(return_value=evidence))

    async with halt_repo.session() as session:
        details = await read_halt_protection(session, episode, latched_at, active=works[1])

    assert isinstance(details, IncompleteHaltProtection)
    assert details.unresolved_cancels is (pending or unknown)


async def test_the_log_tells_a_busy_pool_from_a_slow_query(
    halt_repo: SQLAlchemyRepository, detail_log: list[str]
) -> None:
    """Say where the time went when the details of a stop came too late.

    Given: A database whose only connection is in use.
    When: Somebody asks for the details of a stop.
    Then: Nothing is known, and the log says that each read still waited for a connection.
    """
    episode, latched_at = await _stopped(halt_repo)
    busy = create_async_engine(halt_repo.db_url, pool_size=1, max_overflow=0)

    async with busy.connect(), AsyncSession(bind=busy) as session:
        details = await read_halt_protection(
            session, episode, latched_at, detail_timeout_seconds=0.05
        )
    await busy.dispose()

    assert details == IncompleteHaltProtection()
    assert len(detail_log) == 3
    for line in detail_log:
        assert " failed with TimeoutError while waiting for a connection, " in line
        assert line.endswith(" of 50 ms")


async def test_the_status_answers_without_the_failed_details(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the published shape of the status when a read fails.

    Given: An active stop whose open positions can't be read.
    When: The owner asks for the status.
    Then: The answer has the usual fields, and the positions are ``null``.
    """
    await stop(halt_repo)
    monkeypatch.setattr(live_halt_protection, "_open_positions", AsyncMock(side_effect=OSError))
    owner = AuthPrincipal(username="owner", role=UserRole.ADMIN, user_public_id="owner-id")

    async with _client(halt_repo, owner) as client:
        status = await client.get("/api/live-halt/status")

    assert status.status_code == 200
    assert status.json()["protection"] == {
        "protective_cancels_state": "unknown",
        "cancelled_protective_orders": None,
        "open_positions": None,
    }


async def test_a_stop_reads_its_details_without_the_writer_lock(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let other writers go on while the answer to a stop is put together.

    Given: An active stop with nothing left to cancel.
    When: The operator repeats it.
    Then: Another writer gets the lock while the details are read. They had five seconds,
        and they are in the report.
    """
    await stop(halt_repo)
    details = HaltProtection("known", (), (HaltOpenPosition(HALT_WALLET, "BTC-USD", "long", 1.0),))
    budgets: list[float] = []

    async def read(
        _session: AsyncSession,
        _episode: str,
        _latched_at: datetime,
        *,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        """Write something else during the read."""
        budgets.append(detail_timeout_seconds)
        async with asyncio.timeout(5), halt_repo.session() as other:
            await reserve_live_halt_write(other)
        return details

    monkeypatch.setattr(live_halt_sweep, "read_halt_protection", read)

    report = await stop(halt_repo, "Once more")

    assert report.already_latched and report.sweep_error is None
    assert report.protection == details
    assert budgets == [5.0]


async def test_a_stop_keeps_its_cancels_when_the_details_fail(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never report a finished sweep as failed because of the details that follow it.

    Given: A resting order, and details that fail as a whole and not in a single read.
    When: The operator stops live trading.
    Then: The report has the requested cancel, no error of the sweep and incomplete details.
    """
    await add_rows(halt_repo, halt_order("resting"))
    monkeypatch.setattr(
        live_halt_sweep, "read_halt_protection", AsyncMock(side_effect=RuntimeError)
    )

    report = await stop(halt_repo)

    assert report.state.latched
    assert [(result.client_order_id, result.outcome) for result in report.results] == [
        ("resting", "requested")
    ]
    assert report.sweep_error is None
    assert report.protection == IncompleteHaltProtection()


async def test_a_stop_that_is_released_at_once_has_no_details(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report a release that comes between a stop and its sweep as it is.

    Given: An owner who releases the stop before its sweep starts.
    When: The sweep runs.
    Then: The report says released, without an error and without details.
    """
    sweep = live_halt_sweep.sweep_live_halt
    await set_live_mode(halt_repo, "halted")

    async def release_first(
        repository: SQLAlchemyRepository, actor: LiveHaltActor
    ) -> LiveHaltSweepReport:
        """Release the stop, then sweep."""
        async with repository.session() as session:
            episode = str((await latch_live_halt(session, "Again", OWNER_ACTOR)).state.episode_id)
        await commit_live_halt_write(
            repository,
            partial(reset_live_halt, reason="Reviewed", actor=OWNER_ACTOR, episode_id=episode),
        )
        return await sweep(repository, actor)

    monkeypatch.setattr(live_halt_sweep, "sweep_live_halt", release_first)

    report = await stop(halt_repo)

    assert not report.state.latched
    assert report.sweep_error is None
    assert report.protection == HaltProtection()


async def test_the_background_sweep_reads_no_details(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep reads that only a person needs out of a sweep that runs every five seconds.

    Given: An active stop with a resting order.
    When: The trader's sweeper runs.
    Then: The order gets its cancel, and nothing has looked up the stop's details.
    """
    await add_rows(halt_repo, halt_order("resting"))
    async with halt_repo.session() as session:
        await latch_live_halt(session, "Drawdown", SYSTEM_ACTOR)
        await session.commit()
    read = AsyncMock(return_value=HaltProtection())
    monkeypatch.setattr(live_halt_sweep, "read_halt_protection", read)

    await LiveHaltSweeper(halt_repo).run_once()

    assert [cancel.client_order_id for cancel in await _cancels(halt_repo)] == ["resting"]
    read.assert_not_awaited()
