"""Page the owner for every live halt latch, whatever wrote it."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import update

from snapper.application.notify import live_halt_paging
from snapper.application.notify.live_halt_paging import LiveHaltPagingScanner
from snapper.application.notify.live_halt_paging import resolve_live_halt_recipients
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.data.models import LiveHaltLatch
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import set_live_mode

_USERS = {"user-a": "operator-a", "user-b": None}


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _latch(repository: SQLAlchemyRepository, actor: LiveHaltActor = SYSTEM_ACTOR) -> str:
    """Latch through the session-level contract of an automatic trigger."""
    async with repository.session() as session:
        state = (await latch_live_halt(session, "Drawdown over 50 EUR", actor)).state
        await session.commit()
    assert state.episode_id is not None
    return state.episode_id


def _scanner(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, emit: AsyncMock
) -> LiveHaltPagingScanner:
    """Bind a scanner to fixed recipients and a persistence double with real dedup memory."""
    stored: set[tuple[str, str]] = set()

    async def persist(row: AlertEventInsertRow, _now: datetime) -> None:
        stored.add((row["user_public_id"], str(row["dedup_key"])))

    async def known(
        *, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[dict[str, str]]:
        return [{}] if (user_public_id, dedup_key) in stored else []

    if emit.side_effect is None:
        emit.side_effect = persist
    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=_USERS)
    )
    monkeypatch.setattr(repository, "list_alert_events_with_dedup_key", known)
    return LiveHaltPagingScanner(repo=repository, emit_alert_row=emit, interval_seconds=0)


async def test_every_episode_is_paged_once_per_recipient(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send one safety-critical page per episode and user, for any trigger.

    Given: A released latch, then an automatic stop that is reset before the next
        scan, then a second stop.
    When: The scanner runs after each step and again without a change.
    Then: Nothing is sent while released, and each episode is paged exactly once.
    """
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    await scanner.run_once()
    emit.assert_not_awaited()
    first = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=first)
        await session.commit()
    await scanner.run_once()
    second = await _latch(halt_repo, LiveHaltActor("operator", "desk", "cli"))
    await scanner.run_once()
    await scanner.run_once()
    rows = [call.args[0] for call in emit.await_args_list]
    assert [(r["user_public_id"], r["dedup_key"]) for r in rows] == [
        ("user-a", f"live_halt.{first}"),
        ("user-b", f"live_halt.{first}"),
        ("user-a", f"live_halt.{second}"),
        ("user-b", f"live_halt.{second}"),
    ]
    assert all(r["alert_type"] == "live_halt_latched" for r in rows)
    assert all(r["is_safety_critical"] is True and r["priority"] == "high" for r in rows)
    assert [r["operator_public_id"] for r in rows[:2]] == ["operator-a", None]
    assert "Drawdown over 50 EUR" in rows[0]["body"]


async def test_old_released_episodes_are_history(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Page an active stop however old it is, but no long-released one.

    Given: A stop from last month.
    When: The scanner runs while it is active and after it was closed.
    Then: Only the active one is paged.
    """
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    episode = await _latch(halt_repo)
    async with halt_repo.session() as session:
        await session.execute(
            update(LiveHaltLatch)
            .where(LiveHaltLatch.episode_id == episode)
            .values(latched_at=datetime.now(UTC) - timedelta(days=30))
        )
        await session.commit()
    await scanner.run_once()
    assert emit.await_count == 2
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    emit.reset_mock()
    await _scanner(halt_repo, monkeypatch, emit).run_once()
    emit.assert_not_awaited()


async def test_failed_page_is_isolated_and_retried(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the stop and the other recipients when one page fails.

    Given: A stop and a delivery that fails for the first recipient.
    When: The scanner runs, and runs again.
    Then: The second recipient is paged both times it is asked, and nothing is raised.
    """
    await _latch(halt_repo)
    emit = AsyncMock(side_effect=[OSError, None, None, None])
    scanner = _scanner(halt_repo, monkeypatch, emit)
    await scanner.run_once()
    await scanner.run_once()
    assert [call.args[0]["user_public_id"] for call in emit.await_args_list] == [
        "user-a",
        "user-b",
        "user-a",
        "user-b",
    ]


async def test_stop_without_recipients_is_logged(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not fail when there is nobody to page.

    Given: A stop and no recipients.
    When: The scanner runs.
    Then: It sends nothing and returns.
    """
    await _latch(halt_repo)
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value={})
    )
    await scanner.run_once()
    emit.assert_not_awaited()


async def test_recipients_are_live_wallet_owners_and_reset_holders() -> None:
    """Reach the drift paging owners of live wallets and whoever can reset.

    Given: A live and a paper wallet, an owner of the live one, and an administrator.
    When: The recipients are resolved.
    Then: The owner keeps the operator, the administrator has none, and paper is ignored.
    """
    repo = MagicMock(spec=Repository)
    repo.list_active_wallet_credentials = AsyncMock(
        return_value=[
            {"wallet_public_id": "live", "exchange": "kraken"},
            {"wallet_public_id": "paper", "exchange": "paper"},
        ]
    )
    repo.list_active_scope_grants_for_wallet = AsyncMock(
        return_value=[{"operator_public_id": "operator-a"}]
    )
    repo.list_users_with_operator_membership = AsyncMock(return_value=["user-a"])
    repo.list_users_with_permission = AsyncMock(return_value=["user-a", "user-b"])
    now = datetime.now(UTC)
    assert await resolve_live_halt_recipients(repo, now) == _USERS
    repo.list_active_scope_grants_for_wallet.assert_awaited_once_with("live", now)
    repo.list_users_with_permission.assert_awaited_once_with("reset:live_halt")


async def test_loop_survives_a_failed_scan(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep scanning after an error and stop cleanly.

    Given: A scanner whose first pass fails.
    When: It is started, recovers, and is stopped twice.
    Then: A later pass runs and no task is left.
    """
    scanner = _scanner(halt_repo, monkeypatch, AsyncMock())
    recovered = asyncio.Event()
    passes = 0

    async def scan() -> None:
        nonlocal passes
        passes += 1
        if passes == 1:
            raise OSError
        recovered.set()

    monkeypatch.setattr(scanner, "run_once", scan)
    await scanner.start()
    await asyncio.wait_for(recovered.wait(), 5)
    await scanner.stop()
    await scanner.stop()
    assert scanner._loop_task is None
