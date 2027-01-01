"""Exercise what a stop reports when the reads of its details fail."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from functools import partial
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.application.trade import live_halt
from snapper.application.trade import live_halt_protection
from snapper.application.trade import live_halt_sweep
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import audit_live_halt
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
from snapper.core.json_types import JsonObject
from snapper.data.models import Control
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.trade.test_live_halt import _client
from tests.application.trade.test_live_halt_sweep import _cancels
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position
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


async def _seed_venue_credentials(
    repository: SQLAlchemyRepository, credentials: tuple[tuple[str, str], ...]
) -> None:
    """Record configured venue scopes without usable credentials."""
    async with repository.session() as session:
        session.add_all(
            [
                WalletCredential(
                    public_id=str(uuid7()),
                    wallet_public_id=wallet,
                    exchange=venue,
                    credential_type="api_key_secret",
                    encrypted_payload="unused by the protection reader",
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=datetime.now(UTC),
                )
                for wallet, venue in credentials
            ]
        )
        await session.commit()


@pytest.fixture
async def multi_venue_stop(halt_repo: SQLAlchemyRepository) -> tuple[str, datetime]:
    """Stop an exposed wallet with both Spot and Futures reader credentials."""
    await _seed_venue_credentials(
        halt_repo,
        ((HALT_WALLET, "kraken"), (HALT_WALLET, "kraken_futures"), (str(uuid7()), "walutomat")),
    )
    await seed_position(halt_repo, 1)
    return await _stopped(halt_repo)


async def _inventory_audit(
    repository: SQLAlchemyRepository,
    episode: str,
    message_type: str,
    fields: JsonObject,
    *,
    wallet: str = HALT_WALLET,
) -> None:
    """Record a durable audit event for the wallet during this episode."""
    async with repository.session() as session:
        audit_live_halt(
            session,
            message_type,
            {"episode_id": episode, "wallet_public_id": wallet, **fields},
            HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
        )
        await session.commit()


@pytest.mark.parametrize("payload", ["[]", '{"episode_id":"another-episode"}'])
async def test_released_stop_rejects_an_invalid_latch_audit(
    halt_repo: SQLAlchemyRepository, payload: str
) -> None:
    """Keep protection unknown when the historical protocol marker is invalid.

    Given: The released episode's audit is not an object or names a different episode.
    When: The protection reader checks the venue inventory requirement.
    Then: The marker read fails and the released protection report stays incomplete.
    """
    episode = str(uuid7())
    latched_at = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add(
            Control(
                transport="cli",
                direction="inbound",
                message_type="live-halt-latch",
                outcome="ok",
                payload=payload,
                client_public_id=episode,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=latched_at,
            )
        )
        await session.commit()

        with pytest.raises(ValueError, match="Invalid stop episode audit"):
            await live_halt_protection._uses_venue_inventory(session, episode)
        report = await read_halt_protection(session, episode, latched_at, active=False)
    assert isinstance(report, IncompleteHaltProtection)
    assert report.protective_cancels_state == "unknown"


async def test_protection_needs_its_first_scan_and_reopens_for_a_new_wallet(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Wait for the first venue scan and include a wallet that only has a native order.

    Given: Two configured venues for separate wallets without local exposure or commands.
    When: Spot first reports no orders and another guard later confirms a protective cancel.
    Then: The report is pending before any scan, and the newly discovered wallet needs its own scan.
    """
    other_wallet = str(uuid7())
    await _seed_venue_credentials(
        halt_repo, ((HALT_WALLET, "kraken"), (other_wallet, "kraken_futures"))
    )
    episode, latched_at = await _stopped(halt_repo)
    async with halt_repo.session() as session:
        first = await read_halt_protection(session, episode, latched_at)
    assert first == HaltProtection("pending", None, ())

    await _inventory_audit(halt_repo, episode, "live-halt-inventory", {"exchange": "kraken"})
    async with halt_repo.session() as session:
        scanned = await read_halt_protection(session, episode, latched_at)
    assert scanned == HaltProtection("known", (), ())

    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-venue-target",
        {
            "exchange": "kraken_futures",
            "instrument": "ETH-USD-PERP",
            "client_order_id": None,
            "exchange_order_id": "venue-only-limit",
            "order_type": "limit",
            "reduce_only": False,
            "venue_status": "open",
        },
        wallet=other_wallet,
    )
    async with halt_repo.session() as session:
        discovering = await read_halt_protection(session, episode, latched_at)
    assert discovering == HaltProtection("pending", None, ())

    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-venue-cancel",
        {
            "exchange": "kraken_futures",
            "instrument": "ETH-USD-PERP",
            "client_order_id": None,
            "exchange_order_id": "venue-only-stop",
            "order_type": "stop-loss",
            "reduce_only": True,
            "venue_status": "canceled",
        },
        wallet=other_wallet,
    )
    async with halt_repo.session() as session:
        reopened = await read_halt_protection(session, episode, latched_at)
    assert reopened.protective_cancels_state == "pending"
    assert reopened.cancelled_protective_orders is not None
    assert [row.wallet_public_id for row in reopened.cancelled_protective_orders] == [other_wallet]

    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-inventory",
        {"exchange": "kraken_futures"},
        wallet=other_wallet,
    )
    async with halt_repo.session() as session:
        final = await read_halt_protection(session, episode, latched_at)
    assert final.protective_cancels_state == "known"
    assert final.cancelled_protective_orders == reopened.cancelled_protective_orders


async def test_protection_waits_for_each_venue_and_keeps_late_cancel(
    halt_repo: SQLAlchemyRepository, multi_venue_stop: tuple[str, datetime]
) -> None:
    """Do not finalize a wallet after the first venue has finished.

    Given: One exposed wallet and two live venue credentials at the time of the stop.
    When: Spot completes and Futures confirms a cancel before finishing its inventory.
    Then: The cancel is visible while still pending, and both receipts are required for known.
    """
    episode, latched_at = multi_venue_stop
    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-inventory",
        {"exchange": "kraken", "inventory_scope": "wallet_venue"},
    )
    async with halt_repo.session() as session:
        first = await read_halt_protection(session, episode, latched_at)
    assert first.protective_cancels_state == "pending"
    assert first.cancelled_protective_orders is None

    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-venue-cancel",
        {
            "exchange": "kraken_futures",
            "instrument": "ETH-USD-PERP",
            "client_order_id": None,
            "exchange_order_id": "venue-stop",
            "order_type": "stop-loss",
            "reduce_only": True,
            "venue_status": "canceled",
        },
    )
    async with halt_repo.session() as session:
        pending = await read_halt_protection(session, episode, latched_at)
    assert pending.protective_cancels_state == "pending"
    assert pending.cancelled_protective_orders is not None
    assert [row.exchange_order_id for row in pending.cancelled_protective_orders] == ["venue-stop"]

    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-inventory",
        {"exchange": "kraken_futures", "inventory_scope": "wallet_venue"},
    )
    async with halt_repo.session() as session:
        final = await read_halt_protection(session, episode, latched_at)
    assert final.protective_cancels_state == "known"
    assert final.cancelled_protective_orders == pending.cancelled_protective_orders


async def test_protection_adds_a_guarded_scope_that_appears_during_the_stop(
    halt_repo: SQLAlchemyRepository, multi_venue_stop: tuple[str, datetime]
) -> None:
    """Include a venue that becomes visible for the same wallet after the latch.

    Given: Spot and Futures have completed the configured inventory at the latch.
    When: A Walutomat order is audited for the same wallet before its inventory completes.
    Then: The later venue's receipt is required even for a non-protective order.
    """
    episode, latched_at = multi_venue_stop
    for venue in ("kraken", "kraken_futures"):
        await _inventory_audit(
            halt_repo,
            episode,
            "live-halt-inventory",
            {"exchange": venue, "inventory_scope": "wallet_venue"},
        )
    async with halt_repo.session() as session:
        initial = await read_halt_protection(session, episode, latched_at)
    assert initial.protective_cancels_state == "known"

    await _inventory_audit(
        halt_repo,
        episode,
        "live-halt-venue-target",
        {
            "exchange": "walutomat",
            "instrument": "EUR-PLN",
            "client_order_id": None,
            "exchange_order_id": "venue-limit",
            "order_type": "limit",
            "reduce_only": False,
            "venue_status": "open",
        },
    )
    async with halt_repo.session() as session:
        pending = await read_halt_protection(session, episode, latched_at)
    assert pending.protective_cancels_state == "pending"
    assert pending.cancelled_protective_orders is None


@pytest.mark.parametrize(
    ("new_protocol", "fields", "released_state"),
    [
        (False, {}, "known"),
        (False, {"exchange": "kraken"}, "known"),
        (True, None, "pending"),
        (True, {"exchange": "kraken"}, "pending"),
        (True, {"exchange": "kraken", "inventory_scope": "wallet_venue"}, "pending"),
    ],
)
async def test_released_stop_uses_its_original_inventory_contract(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    new_protocol: bool,
    fields: JsonObject | None,
    released_state: str,
) -> None:
    """Keep old released stops readable and preserve venue gaps for newly released stops.

    Given: A stop with two live venue credentials and at most one receipt.
    When: The episode is read while active and again after the owner can release it.
    Then: Active details are pending, and released details use the recorded scope contract.
    """

    def legacy_audit(
        session: AsyncSession, message_type: str, document: JsonObject, write: HaltWrite
    ) -> None:
        """Use the latch audit shape emitted before the venue-specific protocol."""
        original = dict(document)
        original.pop("inventory_scope", None)
        audit_live_halt(session, message_type, original, write)

    await _seed_venue_credentials(
        halt_repo, ((HALT_WALLET, "kraken"), (HALT_WALLET, "kraken_futures"))
    )
    await seed_position(halt_repo, 1)
    with monkeypatch.context() as legacy:
        if not new_protocol:
            legacy.setattr(live_halt, "audit_live_halt", legacy_audit)
        episode, latched_at = await _stopped(halt_repo)
    if fields is not None:
        await _inventory_audit(halt_repo, episode, "live-halt-inventory", fields)
    async with halt_repo.session() as session:
        active = await read_halt_protection(session, episode, latched_at)
    assert active.protective_cancels_state == "pending"

    await set_live_mode(halt_repo, "halted")
    await commit_live_halt_write(
        halt_repo,
        partial(reset_live_halt, reason="Reviewed", actor=OWNER_ACTOR, episode_id=episode),
    )
    async with halt_repo.session() as session:
        historical = await read_halt_protection(session, episode, latched_at, active=False)
    assert historical.protective_cancels_state == released_state
    assert historical.cancelled_protective_orders == (() if released_state == "known" else None)
    assert historical.open_positions is None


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
