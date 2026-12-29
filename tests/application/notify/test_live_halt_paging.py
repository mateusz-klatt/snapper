"""Page the owner for every live halt latch, whatever wrote it."""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.dialects import postgresql

from snapper.application.notify import live_halt_paging
from snapper.application.notify.live_halt_paging import LiveHaltPagingScanner
from snapper.application.notify.live_halt_paging import resolve_live_halt_recipients
from snapper.application.trade import live_halt
from snapper.application.trade import live_halt_protection
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltResetAcknowledgement
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltProtectiveCancel
from snapper.application.trade.live_halt_protection import HaltRevokedKeptOrder
from snapper.application.trade.live_halt_protection import read_halt_protection
from snapper.data.live_halt_store import ContradictedOrder
from snapper.data.live_halt_store import LatchedEpisode
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.i18n.catalog import resolve_alert_strings
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position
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
    assert "Drawdown over 50 EUR" not in rows[0]["body"]
    payload = rows[0]["payload"]
    assert payload is not None
    assert "reason" not in payload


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


@pytest.mark.halt_read_bound
async def test_protection_page_waits_for_details_and_survives_restart(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deliver and deduplicate a scoped detail page.

    Given: A committed halt and three recipients with different wallet access.
    When: The scanner sees pending details, then confirmed facts, then restarts.
    Then: The initial alert precedes detail reads and eligible recipients get one follow-up.
    """
    episode = await _latch(halt_repo)
    owner, resetter, other_owner = (str(uuid7()) for _ in range(3))
    recipients = {owner: "operator-a", resetter: None, other_owner: "operator-b"}
    emitted: list[AlertEventInsertRow] = []

    async def persist(row: AlertEventInsertRow, now: datetime) -> None:
        stored = AlertEventInsertRow(**row, session_id=str(uuid7()), sequence_id=1, timestamp=now)
        if await halt_repo.insert_alert_event_if_dedup_absent(stored):
            emitted.append(row)

    details = HaltProtection(
        "known",
        (
            HaltProtectiveCancel(
                "wallet-a", "kraken", "BTC-USD", "loss", "venue-loss", "stop-loss", True
            ),
        ),
        (HaltOpenPosition("wallet-a", "BTC-USD", "long", 2.5),),
    )

    async def read(
        _session: object,
        _episode: str,
        _latched_at: datetime,
        *,
        active: bool,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        assert active
        assert (
            live_halt_protection._DETAILS_TIMEOUT_SECONDS
            < detail_timeout_seconds
            <= live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS
        )
        assert len(emitted) >= 3
        return details

    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=recipients)
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={owner: "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=[resetter]))
    scanner = LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist)
    monkeypatch.setattr(
        live_halt_paging, "read_halt_protection", AsyncMock(return_value=HaltProtection("pending"))
    )
    await scanner.run_once()
    initial = [row["payload"] for row in emitted]
    assert len(initial) == 3
    for payload in initial:
        assert payload is not None
        assert payload["protective_cancels_state"] == "pending"
        assert payload["cancelled_protective_orders"] is payload["open_positions"] is None

    monkeypatch.setattr(live_halt_paging, "read_halt_protection", read)
    await scanner.run_once()
    await LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist).run_once()
    followups = emitted[3:]
    assert {row["user_public_id"] for row in followups} == {owner, resetter}
    assert len(followups) == 2
    for row in followups:
        assert row["dedup_key"] == f"live_halt.{episode}.protection"
        assert row["thread_key"] == emitted[0]["thread_key"]
        assert "BTC-USD stop-loss reduce-only (loss)" in row["body"]
        assert "BTC-USD long 2.5" in row["body"]


@pytest.mark.parametrize(
    ("state", "confirmed"), [("known", False), ("pending", False), ("pending", True)]
)
async def test_follow_up_only_when_final_or_after_five_minutes(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    state: Literal["known", "pending"],
    confirmed: bool,
) -> None:
    """Report a known position while protective outcomes are still settling.

    Given: A live position and incomplete protective cancel details.
    When: A scan runs before and after the sweep window.
    Then: The first page goes out immediately and one follow-up includes available facts.
    """
    await _latch(halt_repo)
    async with halt_repo.session() as session:
        started = (await read_live_halt(session)).latched_at
    assert started is not None
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    cancels = (
        (HaltProtectiveCancel("wallet", "kraken", "BTC-USD", None, "venue-id", "stop-loss", False),)
        if confirmed
        else None
    )
    details = HaltProtection(state, cancels, (HaltOpenPosition("wallet", "BTC-USD", "short", 2.5),))
    owners = AsyncMock(return_value={"user-a": "operator-a", "user-b": "operator-a"})
    monkeypatch.setattr(live_halt_paging, "resolve_portfolio_drift_recipient_operators", owners)
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=[]))
    monkeypatch.setattr(live_halt_paging, "read_halt_protection", AsyncMock(return_value=details))
    await scanner.run_once()
    assert emit.await_count == (4 if state == "known" else 2)
    await scanner.run_once(started + timedelta(minutes=4, seconds=59))
    assert emit.await_count == (4 if state == "known" else 2)
    await scanner.run_once(started + timedelta(minutes=5))
    await scanner.run_once(started + timedelta(minutes=6))
    assert emit.await_count == 4
    body = emit.await_args_list[-1].args[0]["body"]
    assert "BTC-USD short 2.5" in body
    if confirmed:
        assert "(venue-id) (other outcomes pending)" in body


def test_wallet_page_distinguishes_flat_from_unknown() -> None:
    """Keep known empty positions through recipient filtering and rendering.

    Given: A protective cancel in a flat wallet, and a separate missing projection.
    When: The follow-up is restricted to that wallet.
    Then: Its body and payload distinguish an empty projection from an unknown one.
    """
    flat = live_halt_paging._scoped_protection(HaltProtection("known", (), ()), {"wallet"})
    assert live_halt_paging._protection_payload(flat)["open_positions"] == []
    assert "Open positions: none." in live_halt_paging._protection_body(flat)
    unknown = live_halt_paging._scoped_protection(HaltProtection(), {"wallet"})
    assert live_halt_paging._protection_payload(unknown)["open_positions"] is None
    assert "Open positions: unknown." in live_halt_paging._protection_body(unknown)


async def test_deadline_reports_even_missing_details(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A complete outage cannot suppress the five-minute warning.

    Given: No venue or position details are available.
    When: Five minutes elapse.
    Then: The follow-up explicitly reports unknown outcomes.
    """
    await _latch(halt_repo)
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(
        live_halt_paging, "read_halt_protection", AsyncMock(return_value=HaltProtection())
    )
    await scanner.run_once(datetime.now(UTC) + timedelta(minutes=5))
    assert emit.await_count == 4
    assert "remain unknown" in emit.await_args_list[-1].args[0]["body"]


@pytest.mark.halt_read_bound
async def test_protection_page_uses_wider_detail_timeout_than_status_endpoint(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep slow background detail reads from turning follow-up pages into unknown.

    Given: A latched halt where reading open positions takes a little longer than the
        interactive default timeout, but far less than the 5 s paging budget.
    When: ``read_halt_protection`` runs with its default budget and then
        ``LiveHaltPagingScanner`` runs at ``latched_at + 5 min``.
    Then: The default interactive read degrades to ``unknown`` while the pager
        follow-up resolves ``known`` with the real open position.
    """
    episode = await _latch(halt_repo)
    async with halt_repo.session() as session:
        started = (await read_live_halt(session)).latched_at
    assert started is not None

    async def slow_positions(_session: object) -> tuple[HaltOpenPosition, ...]:
        await asyncio.sleep(live_halt_protection._DETAILS_TIMEOUT_SECONDS + 0.1)
        return (HaltOpenPosition(HALT_WALLET, "BTC-USD", "long", 1.5),)

    monkeypatch.setattr(live_halt_protection, "_open_positions", slow_positions)

    async with halt_repo.session() as session:
        interactive = await live_halt_protection.read_halt_protection(session, episode, started)
    assert interactive.protective_cancels_state == "unknown"
    assert interactive.open_positions is None

    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=["user-b"]))

    await scanner.run_once(started + timedelta(minutes=5))
    followups = [
        call.args[0]
        for call in emit.await_args_list
        if call.args[0]["dedup_key"] == f"live_halt.{episode}.protection"
    ]
    assert len(followups) == 2
    for row in followups:
        payload = row["payload"]
        assert payload is not None
        assert payload["protective_cancels_state"] == "known"
        assert "BTC-USD long 1.5" in row["body"]
        assert "remain unknown" not in row["body"]


@pytest.mark.halt_read_bound
async def test_multiple_episodes_with_hanging_reads_stay_within_one_pass_budget(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound one scan pass to a single budget even across multiple hanging episodes.

    Given: Two released episodes and one active episode whose detail queries all
        hang indefinitely, with the pass budget narrowed to 0.25 s and the released
        reserve narrowed to 0.05 s for speed.
    When: ``LiveHaltPagingScanner.run_once`` executes one pass.
    Then: The active episode runs first with concurrent detail reads, the first
        released episode gets the bounded reserve, remaining episodes skip once the
        reserve expires, and total pass duration stays near one budget.
    """
    now = datetime.now(UTC)
    episodes = [
        LatchedEpisode(
            "ep-rel-1", "drawdown", "system", "drawdown", now - timedelta(hours=3), False
        ),
        LatchedEpisode(
            "ep-rel-2", "drawdown", "system", "drawdown", now - timedelta(hours=2), False
        ),
        LatchedEpisode(
            "ep-active", "drawdown", "system", "drawdown", now - timedelta(minutes=1), True
        ),
    ]
    seen_episodes: list[str] = []

    async def hang_venue(_session: object, episode_id: str) -> object:
        seen_episodes.append(episode_id)
        await asyncio.Event().wait()
        return None

    async def hang_commands(_session: object, _episode_id: str, _latched_at: datetime) -> object:
        await asyncio.Event().wait()
        return None

    async def hang_positions(_session: object) -> object:
        await asyncio.Event().wait()
        return None

    async def hang_kept(_session: object, _episode_id: str) -> object:
        await asyncio.Event().wait()
        return None

    contradicted_reader = AsyncMock(return_value=())
    revoked_reader = AsyncMock(return_value=())
    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 0.25)
    monkeypatch.setattr(live_halt_paging, "_RELEASED_RESERVE_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(live_halt_paging, "latched_episodes", AsyncMock(return_value=episodes))
    monkeypatch.setattr(live_halt_paging, "contradicted_orders", contradicted_reader)
    monkeypatch.setattr(live_halt_paging, "read_revoked_kept_halt_orders", revoked_reader)
    monkeypatch.setattr(live_halt_protection, "_venue_cancels", hang_venue)
    monkeypatch.setattr(live_halt_protection, "_command_cancels", hang_commands)
    monkeypatch.setattr(live_halt_protection, "_open_positions", hang_positions)
    monkeypatch.setattr(live_halt_protection, "_kept_orders", hang_kept)

    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    started = time.monotonic()
    await scanner.run_once(now)
    elapsed = time.monotonic() - started

    assert seen_episodes == ["ep-active", "ep-rel-1"]
    assert elapsed < 0.75
    assert emit.await_count == 6
    assert contradicted_reader.await_count == 1
    assert revoked_reader.await_count == len(episodes)


async def test_protection_reads_skip_already_paged_episodes_and_retry_on_dedup_error(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Skip protection detail reads once every recipient already received the page.

    Given: One latched episode where every recipient already has the persisted
        ``.protection`` dedup row, and then a transient dedup-check error.
    When: ``LiveHaltPagingScanner.run_once`` executes.
    Then: ``read_halt_protection`` is not called when all recipients already have
        the page, and is called when ``check_dedup_since`` raises.
    """
    episode = await _latch(halt_repo)
    now = datetime.now(UTC)
    recipients = {"user-a": "operator-a", "user-b": None}

    for user, operator in recipients.items():
        await halt_repo.insert_alert_event_if_dedup_absent(
            AlertEventInsertRow(
                user_public_id=user,
                operator_public_id=operator,
                wallet_public_id=None,
                alert_type=live_halt_paging.LIVE_HALT_ALERT_TYPE,
                priority="high",
                is_safety_critical=True,
                title="Live halt protection update",
                body="done",
                payload={"episode_id": episode},
                dedup_key=f"live_halt.{episode}.protection",
                thread_key=f"snapper.live_halt.{episode}",
                source_topic=None,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=now,
            )
        )

    read_mock = AsyncMock(return_value=HaltProtection("pending"))
    monkeypatch.setattr(live_halt_paging, "read_halt_protection", read_mock)
    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=recipients)
    )
    emit = AsyncMock()
    scanner = LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=emit, interval_seconds=0)

    await scanner.run_once(now + timedelta(seconds=10))
    read_mock.assert_not_awaited()

    monkeypatch.setattr(
        live_halt_paging,
        "check_dedup_since",
        AsyncMock(side_effect=RuntimeError("dedup lookup failed")),
    )
    await scanner.run_once(now + timedelta(seconds=20))
    read_mock.assert_awaited_once()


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


@pytest.mark.parametrize(
    "case",
    [
        ("0.1", "0.6", (), False),
        ("NaN", "0.6", (), False),
        ("0.1", "Infinity", (), False),
        ("0.1", "-0.6", (), False),
        ("0.6", "0.6", (0.0, 0.6), False),
        ("0.6", "0.6", (0.6, 0.0), False),
        ("0", "0.6", (), True),
        (None, "0.6", (), False),
    ],
)
@pytest.mark.parametrize("latch_active", [True, False])
async def test_contradiction_pages_only_wallet_owners_and_resetters(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    case: tuple[str | None, str, tuple[float, ...], bool],
    latch_active: bool,
) -> None:
    """Page contradictory evidence immediately and keep it within its wallet scope.

    Given: A latched halt, a contradictory report and an order still awaiting its fills.
    When: The scanner runs twice before the settlement delay.
    Then: The affected wallet owner and the resetter each get one ERROR page.
    """
    reported, shown, finals, closed = case
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    recipients = _USERS | {"other-wallet-owner": "other-operator"}
    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=recipients)
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=["user-b"]))
    episode = await _latch(halt_repo) if latch_active else None
    await add_rows(
        halt_repo,
        halt_order("contradicted", quantity=0.6, status="cancelled"),
        halt_event("contradicted", side="sell", size=float(shown)),
        halt_order("awaiting-fills", quantity=0.6, status="cancelled"),
    )
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        for client, filled in (("contradicted", reported), ("awaiting-fills", "0.6")):
            session.add(
                LiveWalletReservation(
                    wallet_id=HALT_WALLET, client_id=client, intent={}, upper_eur="60"
                )
            )
            await session.flush()
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=client,
                    fact="unusable_report" if filled is None else "terminal",
                    recorded_at=now,
                    detail=None if filled is None else {"filled": filled},
                )
            )
        if closed:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id="contradicted",
                    fact="closed",
                    recorded_at=now,
                    detail={"basis": "snapshot"},
                )
            )
        await session.commit()
    for total in finals:
        await add_rows(
            halt_repo,
            halt_event("contradicted", side="sell", event_type="order_terminal", total=total),
        )
    await scanner.run_once()
    await scanner.run_once()
    rows: list[AlertEventInsertRow] = [call.args[0] for call in emit.await_args_list]
    assert {
        row["user_public_id"] for row in rows if row["dedup_key"] == f"live_halt.{episode}"
    } == (recipients.keys() if latch_active else set())
    pages = [row for row in rows if row["dedup_key"] != f"live_halt.{episode}"]
    assert [row["user_public_id"] for row in pages] == ["user-a", "user-b"]
    assert len({row["dedup_key"] for row in pages}) == 1
    for row in pages:
        payload = row["payload"]
        assert payload is not None
        assert payload["live_wallet_public_id"] == HALT_WALLET
        assert payload["client_order_id"] == "contradicted"
        assert payload["reported"] == ("NaN" if reported is None else reported)
        assert payload["shown"] == shown
        if finals:
            assert float(str(payload["stated"])) == 0
        assert payload["severity"] == "ERROR"
        assert row["is_safety_critical"] is True
        assert row["priority"] == "high"


async def test_contradiction_pager_skips_aged_closed_history_and_pages_late_fill(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound the 5 s contradiction pager to the paging horizon while paging late fills.

    Given: An aged closed order (30 days old) with an old contradiction, an aged
        unclosed contradiction, and an aged closed order that later receives a
        contradicting fill inside the paging horizon.
    When: The scanner runs before and after the late fill arrives.
    Then: The aged closed history is ignored, the unclosed order is paged, and
        the late fill causes the aged closed order to be paged once it arrives.
    """
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=["user-b"]))

    now = datetime.now(UTC)
    old_at = now - timedelta(days=30)
    async with halt_repo.session() as session:
        for client_id, is_closed in (
            ("old-closed", True),
            ("old-unclosed", False),
            ("old-closed-later-fill", True),
        ):
            session.add(
                LiveWalletReservation(
                    wallet_id=HALT_WALLET, client_id=client_id, intent={}, upper_eur="60"
                )
            )
            await session.flush()
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=client_id,
                    fact="terminal",
                    recorded_at=old_at,
                    detail={"filled": "0"},
                )
            )
            if is_closed:
                session.add(
                    LiveWalletReservationFact(
                        wallet_id=HALT_WALLET,
                        client_id=client_id,
                        fact="closed",
                        recorded_at=old_at,
                        detail={"basis": "snapshot"},
                    )
                )
        for client_id in ("old-closed", "old-unclosed"):
            event = halt_event(client_id, side="sell", size=0.4)
            event.received_at = old_at
            event.timestamp = old_at
            session.add(event)
        await session.commit()

    await scanner.run_once(now)
    first_clients = {
        str((call.args[0]["payload"] or {})["client_order_id"]) for call in emit.await_args_list
    }
    assert first_clients == {"old-unclosed"}

    late = halt_event("old-closed-later-fill", side="sell", size=0.4)
    late.received_at = now - timedelta(minutes=1)
    late.timestamp = late.received_at
    await add_rows(halt_repo, late)

    await scanner.run_once(now)
    all_clients = {
        str((call.args[0]["payload"] or {})["client_order_id"]) for call in emit.await_args_list
    }
    assert all_clients == {"old-unclosed", "old-closed-later-fill"}


def test_protection_body_caps_long_lists_while_keeping_all_sections() -> None:
    """Keep long protection updates within ``alert_events.body`` (500 chars).

    Given: Protection updates with many cancelled orders, open positions, and
        kept reducing orders, plus one single oversized order identifier.
    When: ``_protection_body`` formats each summary.
    Then: Every summary stays at most 500 characters, retains its section
        headers and remainder counts, leaves short positions intact and names
        kept orders that could not be read.
    """
    cancels = tuple(
        HaltProtectiveCancel(
            HALT_WALLET, "kraken", "BTC-EUR", f"c{i:032d}", None, "stop-loss", True
        )
        for i in range(12)
    )
    one_pos = (HaltOpenPosition(HALT_WALLET, "BTC-EUR", "short", 2.5),)
    body = live_halt_paging._protection_body(HaltProtection("known", cancels, one_pos))
    assert len(body) <= 500
    assert body.endswith("Open positions: BTC-EUR short 2.5. Kept reducing orders: unknown.")
    assert "(+" in body and "more)" in body

    many_pos = tuple(
        HaltOpenPosition(HALT_WALLET, f"ASSET{i}-EUR", "long", float(i + 1)) for i in range(15)
    )
    kept = tuple(
        HaltKeptOrder(
            HALT_WALLET,
            "kraken",
            "BTC-EUR",
            f"k{i:032d}",
            None,
            "limit",
            "sell",
            0.25,
            True,
            "reducing",
        )
        for i in range(12)
    )
    full_body = live_halt_paging._protection_body(
        HaltProtection("pending", cancels, many_pos), kept_orders=kept
    )
    assert len(full_body) <= 500
    assert "Cancelled protective orders:" in full_body
    assert "Open positions:" in full_body
    assert "Kept reducing orders:" in full_body
    assert "remain unknown" in full_body

    huge_cancel = (
        HaltProtectiveCancel(HALT_WALLET, "kraken", "BTC-EUR", "x" * 520, None, "stop-loss", True),
    )
    huge_body = live_halt_paging._protection_body(HaltProtection("known", huge_cancel, ()))
    assert len(huge_body) <= 500
    assert "(+1 more)" in huge_body
    assert "Open positions: none." in huge_body


def test_revoked_and_contradicted_alert_bodies_cap_at_500_chars() -> None:
    """Cap variable-length revoked and contradicted alert bodies at 500 characters.

    Given: A revoked kept order with a 600-character reason and a contradicted
        order with a 520-character client order ID.
    When: ``build_revoked_kept_order_alert_row`` and
        ``build_contradicted_order_alert_row`` format each alert row.
    Then: Both bodies are truncated to exactly 500 characters ending with ``…``.
    """
    episode = LatchedEpisode(
        "ep-1", "test", "system", "watchdog", datetime(2026, 12, 26, tzinfo=UTC), True
    )
    revoked = HaltRevokedKeptOrder(
        "cmd-1",
        HALT_WALLET,
        "kraken",
        "BTC-EUR",
        "cid-1",
        None,
        "limit",
        True,
        "r" * 600,
    )
    revoked_row = live_halt_paging.build_revoked_kept_order_alert_row(
        episode, revoked, "user-a", "operator-a"
    )
    assert len(revoked_row["body"]) == 500
    assert revoked_row["body"].endswith("…")

    contradicted = ContradictedOrder(
        HALT_WALLET,
        "c" * 520,
        Decimal("1"),
        Decimal("0"),
        Decimal("0"),
    )
    contradicted_row = live_halt_paging.build_contradicted_order_alert_row(
        contradicted, "user-a", "operator-a"
    )
    assert len(contradicted_row["body"]) == 500
    assert contradicted_row["body"].endswith("…")


def test_live_halt_alert_builders_emit_matching_en_and_pl_catalog_keys() -> None:
    """Every live_halt_paging alert builder round-trips EN and localizes in PL.

    Given: Initial halt, protection follow-up, revoked kept-order, and contradicted-order rows.
    When: ``resolve_alert_strings`` resolves each row in English and Polish.
    Then: English matches the stored fallback strings and Polish renders distinct localized copy.
    """
    episode = LatchedEpisode(
        "ep-loc", "test", "system", "watchdog", datetime(2026, 12, 27, tzinfo=UTC), True
    )
    cancel_item = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-EUR", "c-1", None, "stop-loss", True
    )
    pos_item = HaltOpenPosition(HALT_WALLET, "BTC-EUR", "long", 1.5)
    kept_item = HaltKeptOrder(
        HALT_WALLET, "kraken", "BTC-EUR", "k-1", None, "limit", "sell", 0.5, True, "reducing"
    )
    rows: list[AlertEventInsertRow] = [
        live_halt_paging.build_live_halt_alert_row(episode, "user-a", "operator-a"),
        live_halt_paging.build_live_halt_alert_row(
            episode, "user-a", "operator-a", HaltProtection("known", (), ())
        ),
        live_halt_paging.build_live_halt_alert_row(
            episode,
            "user-a",
            "operator-a",
            HaltProtection("known", (cancel_item,), (pos_item,)),
            kept_orders=(kept_item,),
        ),
        live_halt_paging.build_live_halt_alert_row(
            episode, "user-a", "operator-a", HaltProtection("pending", None, None)
        ),
        live_halt_paging.build_live_halt_alert_row(
            episode,
            "user-a",
            "operator-a",
            HaltProtection("unknown", None, ()),
            kept_orders=(kept_item,),
        ),
        live_halt_paging.build_live_halt_alert_row(
            episode,
            "user-a",
            "operator-a",
            HaltProtection("pending", (cancel_item,), (pos_item,)),
        ),
        live_halt_paging.build_live_halt_alert_row(
            episode,
            "user-a",
            "operator-a",
            HaltProtection("unknown", (cancel_item,), None),
            kept_orders=(kept_item,),
        ),
        live_halt_paging.build_revoked_kept_order_alert_row(
            episode,
            HaltRevokedKeptOrder(
                "cmd-ro",
                HALT_WALLET,
                "kraken",
                "BTC-EUR",
                "cid-ro",
                None,
                "stop-loss",
                True,
                "cash_cover_vanished",
            ),
            "user-a",
            "operator-a",
        ),
        live_halt_paging.build_revoked_kept_order_alert_row(
            episode,
            HaltRevokedKeptOrder(
                "cmd-plain",
                HALT_WALLET,
                "kraken",
                "BTC-EUR",
                None,
                "ex-plain",
                "limit",
                False,
                "venue_attribute_mismatch",
            ),
            "user-a",
            "operator-a",
        ),
        live_halt_paging.build_contradicted_order_alert_row(
            ContradictedOrder(HALT_WALLET, "coid-1", Decimal("0.5"), None, Decimal("0.2")),
            "user-a",
            "operator-a",
        ),
        live_halt_paging.build_contradicted_order_alert_row(
            ContradictedOrder(
                HALT_WALLET, "coid-2", Decimal("0.5"), Decimal("0.5"), Decimal("0.2")
            ),
            "user-a",
            "operator-a",
        ),
        live_halt_paging.build_contradicted_order_alert_row(
            ContradictedOrder(HALT_WALLET, "coid-3", Decimal("NaN"), None, Decimal("0.2")),
            "user-a",
            "operator-a",
        ),
    ]
    for row in rows:
        assert resolve_alert_strings(
            payload=row["payload"],
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="en",
        ) == (row["title"], row["body"])
        pl_title, pl_body = resolve_alert_strings(
            payload=row["payload"],
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="pl",
        )
        assert pl_title != row["title"]
        assert pl_body != row["body"]

    many_positions = tuple(
        HaltOpenPosition(HALT_WALLET, f"ASSET{i:02d}-EUR", "long", float(i + 1)) for i in range(25)
    )
    capped_row = live_halt_paging.build_live_halt_alert_row(
        episode,
        "user-a",
        "operator-a",
        HaltProtection("known", (), many_positions),
    )
    assert len(capped_row["body"]) <= 500
    assert resolve_alert_strings(
        payload=capped_row["payload"],
        fallback_title=capped_row["title"],
        fallback_body=capped_row["body"],
        user_language="en",
    ) == (capped_row["title"], capped_row["body"])


@pytest.mark.parametrize("kind", ["order", "order_skewed_bus_time", "position"])
async def test_released_halt_ignores_post_release_order_and_position(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    kind: Literal["order", "order_skewed_bus_time", "position"],
) -> None:
    """Post-release orders and positions never trigger protection alerts for a released halt.

    Given: A latched halt released with no inventory marker, no overlapping working order,
        no unprojected fills and no overlapping non-flat position, followed by an unrelated
        post-release order (including one with bus timestamp before release) or non-flat
        position (even with a skewed timestamp).
    When: ``read_halt_protection(..., active=False)`` and ``LiveHaltPagingScanner.run_once``
        run past the five-minute follow-up deadline.
    Then: Protection resolves ``known`` with no orders, only the initial stop page is emitted
        per recipient (with dedup intact), and no ``Live halt protection update`` page is sent.
    """
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    async with halt_repo.session() as session:
        latched_at = (
            await live_halt_paging.latched_episodes(session, datetime.min.replace(tzinfo=UTC))
        )[0].latched_at
    after = released.changed_at + timedelta(seconds=10)
    skewed_before = released.changed_at - timedelta(seconds=1)
    if kind in ("order", "order_skewed_bus_time"):
        post_order = halt_order("post-release", status="dispatched")
        post_order.created_at = after
        post_order.timestamp = skewed_before if kind == "order_skewed_bus_time" else after
        post_order.exchange_order_id = None
        await add_rows(halt_repo, post_order)
    else:
        await seed_position(halt_repo, 1.0)
        async with halt_repo.session() as session:
            await session.execute(update(Position).values(timestamp=skewed_before))
            await session.commit()

    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "known"
    assert protection.cancelled_protective_orders == ()
    assert protection.open_positions is None

    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    await scanner.run_once(latched_at + timedelta(minutes=6))
    await scanner.run_once(latched_at + timedelta(minutes=7))
    rows = [call.args[0] for call in emit.await_args_list]
    assert [(r["user_public_id"], r["dedup_key"]) for r in rows] == [
        ("user-a", f"live_halt.{episode}"),
        ("user-b", f"live_halt.{episode}"),
    ]
    assert all(r["title"] == "Live trading stopped" for r in rows)


async def _setup_released_overlap_case(
    halt_repo: SQLAlchemyRepository,
    episode: str,
    latched_at: datetime,
    kind: Literal[
        "override_unresolved_late_fill",
        "position_just_past_latch",
        "unprojected_fill_at_reset",
        "tracked_cancel",
    ],
) -> None:
    """Seed one pre-reset overlap case, reset the halt, then apply any post-reset event."""
    before = latched_at - timedelta(seconds=5)
    override = False
    pre_order: TradeCommand | None = None
    if kind == "override_unresolved_late_fill":
        pre_order = halt_order("pre-unresolved", status="accepted")
        pre_order.created_at = before
        pre_order.timestamp = before
        await add_rows(halt_repo, pre_order)
        override = True
    elif kind == "position_just_past_latch":
        await seed_position(halt_repo, 1.0)
        async with halt_repo.session() as session:
            await session.execute(
                update(Position).values(
                    timestamp=before, known_to=latched_at + timedelta(microseconds=1)
                )
            )
            await session.commit()
    elif kind == "unprojected_fill_at_reset":
        await add_rows(halt_repo, halt_event("unprojected-fill", side="buy", size=1.0))

    async with halt_repo.session() as session:
        released = await reset_live_halt(
            session,
            "Reviewed",
            OWNER_ACTOR,
            episode_id=episode,
            acknowledged=LiveHaltResetAcknowledgement(override_unresolved=override),
        )
        await session.commit()
    after = released.changed_at + timedelta(seconds=10)
    if kind == "override_unresolved_late_fill":
        assert pre_order is not None
        async with halt_repo.session() as session:
            await session.execute(
                update(TradeCommand)
                .where(TradeCommand.public_id == pre_order.public_id)
                .values(status="filled", terminal_at=after)
            )
            await session.commit()
        await seed_position(halt_repo, 1.0)
        async with halt_repo.session() as session:
            await session.execute(update(Position).values(timestamp=after))
            await session.commit()
    elif kind == "tracked_cancel":
        target = halt_order("tracked-ord", status="accepted")
        target.order_type = "stop-loss"
        target.reduce_only = True
        target.created_at = after
        target.timestamp = after
        cancel = TradeCommand(
            public_id=str(uuid7()),
            command_type="cancel",
            shard_key=target.shard_key,
            wallet_public_id=HALT_WALLET,
            exchange="kraken",
            instrument=target.instrument,
            mode="live",
            strategy_id="live_halt",
            client_order_id=target.client_order_id,
            venue_client_id=target.client_order_id,
            idempotency_key=f"live-halt:{episode}:{target.public_id}:1",
            side=target.side,
            order_type=target.order_type,
            quantity=target.quantity,
            supersedes_command_id=target.public_id,
            status="created",
            created_at=latched_at,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=latched_at,
        )
        await add_rows(halt_repo, target, cancel)


@pytest.mark.parametrize(
    "kind",
    [
        "override_unresolved_late_fill",
        "position_just_past_latch",
        "unprojected_fill_at_reset",
        "tracked_cancel",
    ],
)
async def test_released_halt_keeps_overlapping_and_episode_owned_evidence(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    kind: Literal[
        "override_unresolved_late_fill",
        "position_just_past_latch",
        "unprojected_fill_at_reset",
        "tracked_cancel",
    ],
) -> None:
    """Released halts keep inventory requirements and late outcomes via causal reset records.

    Given: A released halt without venue inventory covering: (1) an overridden unresolved
        order that later fills and projects its first non-flat position after release,
        (2) a position closing one microsecond after ``latched_at``, (3) an unprojected live
        fill already committed before reset, or (4) an episode-tracked cancel target.
    When: Scans run at ``latched_at + 4m59s``, ``+5m`` and ``+6m``.
    Then: Protection remains ``pending``, the follow-up waits until the five-minute boundary,
        and emits once per recipient without breaking deduplication.
    """
    episode = await _latch(halt_repo)
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    await set_live_mode(halt_repo, "halted")
    await _setup_released_overlap_case(halt_repo, episode, latched_at, kind)

    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "pending"

    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=["user-b"]))
    await scanner.run_once(latched_at + timedelta(minutes=4, seconds=59))
    assert emit.await_count == 2
    await scanner.run_once(latched_at + timedelta(minutes=5))
    await scanner.run_once(latched_at + timedelta(minutes=6))
    followups = [
        call.args[0]
        for call in emit.await_args_list
        if call.args[0]["dedup_key"] == f"live_halt.{episode}.protection"
    ]
    assert [row["user_public_id"] for row in followups] == ["user-a", "user-b"]
    assert all(row["title"] == "Live halt protection update" for row in followups)


async def test_released_halt_excludes_position_closed_exactly_at_latch(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Half-open SCD2 ``[timestamp, known_to)`` excludes a position ending at ``latched_at``.

    Given: A non-flat position whose ``known_to`` equals ``latched_at`` exactly.
    When: The halt is reset without inventory and protection is read.
    Then: The wallet is excluded from ``exposed_position_wallets`` and protection is ``known``.
    """
    episode = await _latch(halt_repo)
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    await seed_position(halt_repo, 1.0)
    async with halt_repo.session() as session:
        await session.execute(
            update(Position).values(
                timestamp=latched_at - timedelta(seconds=5), known_to=latched_at
            )
        )
        await session.commit()
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    async with halt_repo.session() as session:
        payload = await session.scalar(
            select(Control.payload).where(
                Control.client_public_id == episode,
                Control.message_type == "live-halt-reset",
            )
        )
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert json.loads(payload or "{}")["exposed_position_wallets"] == []
    assert protection.protective_cancels_state == "known"


@pytest.mark.parametrize(
    "payload",
    [
        None,
        "{bad-json",
        "[]",
        json.dumps({"unresolved_orders": "bad"}),
        json.dumps({"unresolved_orders": [], "exposed_position_wallets": "bad"}),
        json.dumps({"unresolved_orders": [], "max_trade_command_id": True}),
        json.dumps({"unresolved_orders": [], "max_trade_command_id": -1}),
    ],
    ids=[
        "missing",
        "invalid-json",
        "non-dict",
        "invalid-unresolved",
        "invalid-exposed-wallets",
        "bool-max-command-id",
        "negative-max-command-id",
    ],
)
async def test_released_protection_falls_back_when_reset_audit_unusable(
    halt_repo: SQLAlchemyRepository, payload: str | None
) -> None:
    """Missing or malformed reset audits fail closed to unbounded reads.

    Given: An episode without a usable ``live-halt-reset`` audit row and a working order.
    When: ``read_halt_protection(..., active=False)`` runs.
    Then: Protection stays ``pending`` instead of silently clearing requirements.
    """
    await add_rows(halt_repo, halt_order("unbounded"))
    if payload is not None:
        async with halt_repo.session() as session:
            session.add(
                Control(
                    transport="rest",
                    direction="inbound",
                    message_type="live-halt-reset",
                    outcome="ok",
                    payload=payload,
                    client_public_id="bad-episode",
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=datetime.now(UTC),
                )
            )
            await session.commit()
    async with halt_repo.session() as session:
        protection = await read_halt_protection(
            session, "bad-episode", datetime.now(UTC) - timedelta(minutes=1), active=False
        )
    assert protection.protective_cancels_state == "pending"


async def test_released_protection_handles_legacy_reset_audit_and_venue_tokens(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Legacy reset audits without ``exposed_position_wallets`` fall back on positions safely.

    Given: A legacy ``live-halt-reset`` row containing only ``unresolved_orders`` with a
        non-UUID venue identity token, plus a non-flat position overlapping the episode.
    When: ``read_halt_protection(..., active=False)`` runs.
    Then: Non-UUID tokens are ignored without crashing and the legacy position fallback keeps
        protection ``pending``.
    """
    episode = await _latch(halt_repo)
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    await seed_position(halt_repo, 1.0)
    async with halt_repo.session() as session:
        session.add(
            Control(
                transport="rest",
                direction="inbound",
                message_type="live-halt-reset",
                outcome="ok",
                payload=json.dumps({"unresolved_orders": [f"{HALT_WALLET}:kraken:venue-1"]}),
                client_public_id=episode,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=datetime.now(UTC),
            )
        )
        await session.commit()
    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "pending"


async def test_released_halt_excludes_position_closed_with_flat_checkpoint(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A flat checkpoint covering the closing fill excludes the wallet from a later halt.

    Given: An opening fill projected into ``Position``, a closing fill committed into a flat
        ``TradeProjectionCheckpoint``, and ``close_position_projection`` run before latching.
    When: A later empty halt resets without inventory, then a subsequent unconsumed fill arrives
        and another halt resets.
    Then: The first reset records ``exposed_position_wallets == []`` and resolves ``known``;
        the later unconsumed fill ahead of the flat checkpoint is captured as ``pending``.
    """
    opening = halt_event("open-fill", side="buy", size=1.0)
    await add_rows(halt_repo, opening)
    open_time = datetime.now(UTC) - timedelta(minutes=2)
    await seed_position(halt_repo, 1.0)
    async with halt_repo.session() as session:
        await session.execute(
            update(Position).values(timestamp=open_time, source_venue_event_id=opening.id)
        )
        instrument_id = await session.scalar(select(Position.instrument_public_id))
        await session.commit()
    assert instrument_id is not None

    closing = halt_event("close-fill", side="sell", size=1.0)
    await add_rows(halt_repo, closing)
    close_time = datetime.now(UTC) - timedelta(minutes=1)
    await add_rows(
        halt_repo,
        TradeProjectionCheckpoint(
            shard_key=closing.shard_key,
            wallet_public_id=HALT_WALLET,
            position_qty=0.0,
            cash=100.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=2.0,
            last_venue_event_id=closing.id,
            checkpoint_at=close_time,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=close_time,
            known_to=KNOWN_TO_MAX,
        ),
    )
    assert await halt_repo.close_position_projection(instrument_id, "live", HALT_WALLET, close_time)

    first = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=first)
        await session.commit()
    async with halt_repo.session() as session:
        payload = await session.scalar(
            select(Control.payload).where(
                Control.client_public_id == first,
                Control.message_type == "live-halt-reset",
            )
        )
        first_protection = await read_halt_protection(session, first, latched_at, active=False)
    assert json.loads(payload or "{}")["exposed_position_wallets"] == []
    assert first_protection.protective_cancels_state == "known"

    await add_rows(halt_repo, halt_event("later-fill", side="buy", size=0.5))
    second = await _latch(halt_repo)
    async with halt_repo.session() as session:
        second_latched_at = (await read_live_halt(session)).latched_at
    assert second_latched_at is not None
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=second)
        await session.commit()
    async with halt_repo.session() as session:
        second_payload = await session.scalar(
            select(Control.payload).where(
                Control.client_public_id == second,
                Control.message_type == "live-halt-reset",
            )
        )
        second_protection = await read_halt_protection(
            session, second, second_latched_at, active=False
        )
    assert json.loads(second_payload or "{}")["exposed_position_wallets"] == [HALT_WALLET]
    assert second_protection.protective_cancels_state == "pending"


async def test_exposed_wallets_at_reset_uses_single_consistent_snapshot(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_exposed_wallets_at_reset`` executes one SQL ``UNION`` so projections cannot interleave.

    Given: An unprojected live ``fill_observed`` event on a wallet with no ``Position`` yet.
    When: ``_exposed_wallets_at_reset`` runs with a spy that simulates a concurrent projection
        commit if a second ``session.scalars`` call were ever issued.
    Then: Exactly one SQL statement executes and the wallet is captured.
    """
    fill = halt_event("race-fill", side="buy", size=1.0)
    await add_rows(halt_repo, fill)
    latched_at = datetime.now(UTC) - timedelta(seconds=5)
    calls = 0
    async with halt_repo.session() as session:
        real_scalars = session.scalars

        async def spy_scalars(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls == 2:
                await seed_position(halt_repo, 1.0)
            return await real_scalars(*args, **kwargs)

        monkeypatch.setattr(session, "scalars", spy_scalars)
        exposed = await live_halt._exposed_wallets_at_reset(session, latched_at)
    assert calls == 1
    assert exposed == [HALT_WALLET]


async def test_reset_captures_non_flat_checkpoint_without_position_row(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A non-flat live ``TradeProjectionCheckpoint`` keeps exposure visible without ``Position``.

    Given: An active non-flat live checkpoint whose ``Position`` projection row has not landed.
    When: A halt resets without working orders or inventory.
    Then: ``exposed_position_wallets`` contains the wallet and protection stays ``pending``.
    """
    fill = halt_event("cp-only-fill", side="buy", size=1.0)
    await add_rows(halt_repo, fill)
    now = datetime.now(UTC) - timedelta(seconds=2)
    await add_rows(
        halt_repo,
        TradeProjectionCheckpoint(
            shard_key=fill.shard_key,
            wallet_public_id=HALT_WALLET,
            position_qty=1.0,
            cash=90.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=1.0,
            last_venue_event_id=fill.id,
            checkpoint_at=now,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=now,
            known_to=KNOWN_TO_MAX,
        ),
    )
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    async with halt_repo.session() as session:
        payload = await session.scalar(
            select(Control.payload).where(
                Control.client_public_id == episode,
                Control.message_type == "live-halt-reset",
            )
        )
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert json.loads(payload or "{}")["exposed_position_wallets"] == [HALT_WALLET]
    assert protection.protective_cancels_state == "pending"


async def _resurrect_rejected_order(
    halt_repo: SQLAlchemyRepository, rejected: TradeCommand, accepted_at: datetime
) -> None:
    """Close a ``rejected`` command version and insert its resurrected ``accepted`` successor."""
    resurrected = halt_order(rejected.client_order_id, status="accepted")
    resurrected.public_id = rejected.public_id
    resurrected.correlation_id = rejected.correlation_id
    resurrected.created_at = rejected.created_at
    resurrected.timestamp = accepted_at
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand).where(TradeCommand.id == rejected.id).values(known_to=accepted_at)
        )
        session.add(resurrected)
        await session.commit()


async def test_released_halt_keeps_resurrected_rejected_command(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pre-reset ``rejected`` order resurrected to ``accepted`` stays visible in the old halt.

    Given: A command rejected before reset (absent from ``unresolved_orders``), plus a second
        command created, rejected and resurrected entirely after reset.
    When: Both transition from ``rejected`` to ``accepted`` post-reset and protection is scanned.
    Then: The pre-reset resurrected command keeps protection ``pending`` and pages at ``+5m``,
        while the post-reset resurrected command does not contaminate an empty released episode.
    """
    pre_rejected = halt_order("false-rejected", status="rejected")
    pre_rejected.terminal_at = pre_rejected.created_at
    await add_rows(halt_repo, pre_rejected)
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    async with halt_repo.session() as session:
        released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    async with halt_repo.session() as session:
        payload = await session.scalar(
            select(Control.payload).where(
                Control.client_public_id == episode,
                Control.message_type == "live-halt-reset",
            )
        )
    assert pre_rejected.public_id not in json.loads(payload or "{}")["unresolved_orders"]

    after = released.changed_at + timedelta(seconds=10)
    await _resurrect_rejected_order(halt_repo, pre_rejected, after)
    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "pending"

    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    await scanner.run_once(latched_at + timedelta(minutes=5))
    followups = [
        call.args[0]
        for call in emit.await_args_list
        if call.args[0]["dedup_key"] == f"live_halt.{episode}.protection"
    ]
    assert [row["user_public_id"] for row in followups] == ["user-a", "user-b"]

    clean_episode_at = datetime.now(UTC)
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == pre_rejected.public_id)
            .values(known_to=clean_episode_at, status="cancelled")
        )
        await session.commit()
    clean_episode = await _latch(halt_repo)
    async with halt_repo.session() as session:
        clean_latched_at = (await read_live_halt(session)).latched_at
    assert clean_latched_at is not None
    async with halt_repo.session() as session:
        clean_released = await reset_live_halt(
            session, "Reviewed", OWNER_ACTOR, episode_id=clean_episode
        )
        await session.commit()
    clean_after = clean_released.changed_at + timedelta(seconds=10)
    post_rejected = halt_order("post-rejected", status="rejected")
    post_rejected.created_at = clean_after
    post_rejected.timestamp = clean_after
    await add_rows(halt_repo, post_rejected)
    await _resurrect_rejected_order(halt_repo, post_rejected, clean_after + timedelta(seconds=1))
    async with halt_repo.session() as session:
        clean_protection = await read_halt_protection(
            session, clean_episode, clean_latched_at, active=False
        )
    assert clean_protection.protective_cancels_state == "known"


@pytest.mark.parametrize("position_timing", ["pre_release", "at_release", "post_release"])
async def test_released_protection_legacy_empty_reset_bounds_positions(
    halt_repo: SQLAlchemyRepository,
    position_timing: Literal["pre_release", "at_release", "post_release"],
) -> None:
    """Legacy empty reset audits treat ``released_at`` as the exclusive upper boundary.

    Given: A valid legacy ``live-halt-reset`` payload containing only empty
        ``unresolved_orders`` and a closed latch version.
    When: A non-flat live position opens before release, exactly at release, or after release.
    Then: Pre-release positions stay ``pending``, while positions at or after ``released_at``
        resolve ``known``.
    """
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    if position_timing == "pre_release":
        await seed_position(halt_repo, 1.0)
        async with halt_repo.session() as session:
            await session.execute(update(Position).values(timestamp=latched_at))
            await session.commit()
    async with halt_repo.session() as session:
        released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.execute(
            update(Control)
            .where(
                Control.client_public_id == episode,
                Control.message_type == "live-halt-reset",
            )
            .values(payload=json.dumps({"unresolved_orders": []}))
        )
        await session.commit()
    if position_timing in ("at_release", "post_release"):
        await seed_position(halt_repo, 1.0)
        offset = timedelta(0) if position_timing == "at_release" else timedelta(seconds=10)
        async with halt_repo.session() as session:
            await session.execute(update(Position).values(timestamp=released.changed_at + offset))
            await session.commit()
    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    expected = "pending" if position_timing == "pre_release" else "known"
    assert protection.protective_cancels_state == expected


@pytest.mark.parametrize("closed_latch", [True, False], ids=["closed-latch", "open-latch"])
async def test_released_protection_legacy_audit_tracks_resurrected_rejected(
    halt_repo: SQLAlchemyRepository, closed_latch: bool
) -> None:
    """Legacy audits without ``max_trade_command_id`` keep pre-release resurrected orders.

    Given: A command rejected before release under a legacy ``live-halt-reset`` payload without
        ``max_trade_command_id``, with either a closed latch or a still-open latch row.
    When: The command transitions from ``rejected`` to ``accepted`` after release and protection
        is read for the episode.
    Then: Protection stays ``pending`` in both closed-latch and open-latch fail-closed paths.
    """
    pre_rejected = halt_order("legacy-false-rejected", status="rejected")
    pre_rejected.terminal_at = pre_rejected.created_at
    await add_rows(halt_repo, pre_rejected)
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    if closed_latch:
        async with halt_repo.session() as session:
            released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
            await session.execute(
                update(Control)
                .where(
                    Control.client_public_id == episode,
                    Control.message_type == "live-halt-reset",
                )
                .values(payload=json.dumps({"unresolved_orders": []}))
            )
            await session.commit()
        released_at = released.changed_at
    else:
        released_at = latched_at + timedelta(seconds=5)
        async with halt_repo.session() as session:
            session.add(
                Control(
                    transport="rest",
                    direction="inbound",
                    message_type="live-halt-reset",
                    outcome="ok",
                    payload=json.dumps({"unresolved_orders": []}),
                    client_public_id=episode,
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=released_at,
                )
            )
            await session.commit()
    after = released_at + timedelta(seconds=10)
    await _resurrect_rejected_order(halt_repo, pre_rejected, after)
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.id == pre_rejected.id)
            .values(timestamp=released_at - timedelta(seconds=1))
        )
        await session.commit()
    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "pending"


async def test_live_checkpoint_predicate_excludes_paper_strategy_tagged_live(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Paper checkpoints whose strategy tag is ``live`` never contaminate live reset snapshots.

    Given: An active non-flat checkpoint on ``paper.BTC-EUR.paper.w000000000010.live``.
    When: A live halt resets and the PostgreSQL predicate dialect helper is compiled.
    Then: ``exposed_position_wallets`` stays empty on SQLite and PostgreSQL compiles
        ``split_part(..., '.', 3) = 'live'``.
    """
    now = datetime.now(UTC) - timedelta(seconds=2)
    await add_rows(
        halt_repo,
        TradeProjectionCheckpoint(
            shard_key="paper.BTC-EUR.paper.w000000000010.live",
            wallet_public_id=HALT_WALLET,
            position_qty=1.0,
            cash=90.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=1.0,
            last_venue_event_id=1,
            checkpoint_at=now,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=now,
            known_to=KNOWN_TO_MAX,
        ),
    )
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    async with halt_repo.session() as session:
        await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    async with halt_repo.session() as session:
        payload = await session.scalar(
            select(Control.payload).where(
                Control.client_public_id == episode,
                Control.message_type == "live-halt-reset",
            )
        )
    assert json.loads(payload or "{}")["exposed_position_wallets"] == []
    compiled = str(
        select(TradeProjectionCheckpoint.wallet_public_id)
        .where(live_halt._live_checkpoint_shard_predicate("postgresql"))
        .compile(dialect=postgresql.dialect())
    )
    assert "split_part(" in compiled


async def test_shared_legacy_shard_key_isolates_wallet_checkpoints(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """One wallet's flat checkpoint never hides or misattributes another wallet's fill.

    Given: Wallet A holds a flat live checkpoint covering event id 10 on a legacy shared
        ``shard_key``, while Wallet B has an uncheckpointed live fill on that same key.
    When: ``_exposed_wallets_at_reset`` runs.
    Then: Wallet B is reported exposed and Wallet A is excluded.
    """
    other_wallet = str(uuid7())
    shared_shard = "kraken.BTC-USD.live"
    now = datetime.now(UTC) - timedelta(seconds=5)
    other_fill = halt_event("other-wallet-fill", side="buy", size=0.5)
    other_fill.shard_key = shared_shard
    other_fill.wallet_public_id = other_wallet
    await add_rows(
        halt_repo,
        other_fill,
        TradeProjectionCheckpoint(
            shard_key=shared_shard,
            wallet_public_id=HALT_WALLET,
            position_qty=0.0,
            cash=100.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=1.0,
            last_venue_event_id=10,
            checkpoint_at=now,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=now,
            known_to=KNOWN_TO_MAX,
        ),
    )
    async with halt_repo.session() as session:
        exposed = await live_halt._exposed_wallets_at_reset(session, now - timedelta(seconds=5))
    assert exposed == [other_wallet]


@pytest.mark.parametrize(
    ("pos_event_offset", "expected"),
    [(0, []), (1, [HALT_WALLET]), (None, [HALT_WALLET])],
    ids=["covered-by-flat-cp", "ahead-of-flat-cp", "null-source-watermark"],
)
async def test_stale_open_position_superseded_only_by_covering_flat_checkpoint(
    halt_repo: SQLAlchemyRepository,
    pos_event_offset: int | None,
    expected: list[str],
) -> None:
    """A stale open ``Position`` is excluded only when a flat live checkpoint supersedes it.

    Given: An active flat live checkpoint at ``last_venue_event_id`` matching a stale open
        non-flat ``Position`` whose ``source_venue_event_id`` equals, exceeds, or is NULL
        relative to that checkpoint.
    When: ``_exposed_wallets_at_reset`` runs.
    Then: Only the position covered by the flat checkpoint is excluded; ahead or NULL rows
        fail closed and keep the wallet exposed.
    """
    await seed_position(halt_repo, 1.0)
    closing = halt_event("stale-close", side="sell", size=1.0)
    await add_rows(halt_repo, closing)
    now = datetime.now(UTC) - timedelta(seconds=5)
    pos_wm = None if pos_event_offset is None else closing.id + pos_event_offset
    async with halt_repo.session() as session:
        await session.execute(update(Position).values(timestamp=now, source_venue_event_id=pos_wm))
        await session.commit()
    await add_rows(
        halt_repo,
        TradeProjectionCheckpoint(
            shard_key=closing.shard_key,
            wallet_public_id=HALT_WALLET,
            position_qty=0.0,
            cash=100.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=2.0,
            last_venue_event_id=closing.id,
            checkpoint_at=now,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=now,
            known_to=KNOWN_TO_MAX,
        ),
    )
    async with halt_repo.session() as session:
        exposed = await live_halt._exposed_wallets_at_reset(session, now + timedelta(seconds=5))
    assert exposed == expected


async def test_stale_open_position_flat_wallet_not_poisoned_by_other_nonflat_wallet(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A non-flat checkpoint on wallet B never cancels wallet A's covering flat checkpoint.

    Given: Wallet A holds a stale open ``Position`` superseded by its active flat live
        checkpoint, while wallet B holds a live ``Position`` and non-flat checkpoint on the
        same instrument.
    When: ``_exposed_wallets_at_reset`` runs and the predicate is compiled for PostgreSQL.
    Then: Only wallet B is returned, and the inner non-flat ``EXISTS`` binds to ``flat_cp``
        without re-introducing ``positions`` in its ``FROM`` clause.
    """
    other_wallet = str(uuid7())
    await seed_position(halt_repo, 1.0)
    closing = halt_event("wallet-a-close", side="sell", size=1.0)
    await add_rows(halt_repo, closing)
    now = datetime.now(UTC) - timedelta(seconds=5)
    async with halt_repo.session() as session:
        await session.execute(
            update(Position).values(timestamp=now, source_venue_event_id=closing.id)
        )
        instrument_id = await session.scalar(select(Position.instrument_public_id))
        await session.commit()
    assert instrument_id is not None
    await add_rows(
        halt_repo,
        TradeProjectionCheckpoint(
            shard_key=closing.shard_key,
            wallet_public_id=HALT_WALLET,
            position_qty=0.0,
            cash=100.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=2.0,
            last_venue_event_id=closing.id,
            checkpoint_at=now,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=now,
            known_to=KNOWN_TO_MAX,
        ),
    )
    async with halt_repo.session() as session:
        session.add(
            Position(
                instrument_public_id=instrument_id,
                mode="live",
                wallet_public_id=other_wallet,
                quantity=1.0,
                realized_pnl=0.0,
                source_venue_event_id=closing.id,
                timestamp=now,
                session_id=str(uuid7()),
                sequence_id=1,
                known_to=KNOWN_TO_MAX,
            )
        )
        session.add(
            TradeProjectionCheckpoint(
                shard_key=f"{closing.shard_key}.w{other_wallet.replace('-', '')[:12]}",
                wallet_public_id=other_wallet,
                position_qty=1.0,
                cash=90.0,
                peak_equity=100.0,
                realized_pnl=0.0,
                turnover=1.0,
                last_venue_event_id=closing.id,
                checkpoint_at=now,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=now,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
    async with halt_repo.session() as session:
        exposed = await live_halt._exposed_wallets_at_reset(session, now + timedelta(seconds=5))
    assert exposed == [other_wallet]
    compiled = str(
        select(Position.wallet_public_id)
        .where(live_halt._stale_position_uncovered_predicate(now + timedelta(seconds=5)))
        .compile(dialect=postgresql.dialect())
    )
    inner_exists = compiled.rsplit("NOT (EXISTS", maxsplit=1)[1]
    assert "positions" not in inner_exists.split("WHERE", maxsplit=1)[0]
    assert "positions.wallet_public_id" not in inner_exists
    assert "trade_projection_checkpoints_1.wallet_public_id" in inner_exists


async def test_closed_overlapping_position_not_pruned_by_flat_checkpoint_during_halt(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A position closed during a halt stays exposed even when a flat checkpoint lands.

    Given: A non-flat live ``Position`` open at ``latched_at`` that is later closed with
        ``known_to > latched_at``, paired with an active flat live checkpoint timestamped
        after ``latched_at``.
    When: ``_exposed_wallets_at_reset`` runs.
    Then: The closed overlapping revision keeps the wallet exposed.
    """
    await seed_position(halt_repo, 1.0)
    closing = halt_event("halt-close", side="sell", size=1.0)
    await add_rows(halt_repo, closing)
    before = datetime.now(UTC) - timedelta(seconds=10)
    latched_at = before + timedelta(seconds=5)
    closed_at = latched_at + timedelta(seconds=5)
    async with halt_repo.session() as session:
        await session.execute(
            update(Position).values(
                timestamp=before, known_to=closed_at, source_venue_event_id=closing.id
            )
        )
        await session.commit()
    await add_rows(
        halt_repo,
        TradeProjectionCheckpoint(
            shard_key=closing.shard_key,
            wallet_public_id=HALT_WALLET,
            position_qty=0.0,
            cash=100.0,
            peak_equity=100.0,
            realized_pnl=0.0,
            turnover=2.0,
            last_venue_event_id=closing.id,
            checkpoint_at=closed_at,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=closed_at,
            known_to=KNOWN_TO_MAX,
        ),
    )
    async with halt_repo.session() as session:
        exposed = await live_halt._exposed_wallets_at_reset(session, latched_at)
    assert exposed == [HALT_WALLET]


async def test_resurrected_rejected_order_survives_pg_sequence_id_gap(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Out-of-order PostgreSQL sequence ids never hide a pre-reset rejected resurrection.

    Given: A pre-reset ``rejected`` command (id ``1``), a concurrent unrelated command that
        commits with a higher id (id ``3``) before reset records ``max_trade_command_id = 3``,
        and the resurrection successor commits afterward with an intermediate id (id ``2``).
    When: ``read_halt_protection(..., active=False)`` runs.
    Then: The resurrected command stays visible and protection remains ``pending``.
    """
    pre_rejected = halt_order("seq-gap-rejected", status="rejected")
    pre_rejected.terminal_at = pre_rejected.created_at
    unrelated = halt_order("unrelated-higher-id", status="cancelled")
    unrelated.terminal_at = unrelated.created_at
    await add_rows(halt_repo, pre_rejected, unrelated)
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    async with halt_repo.session() as session:
        released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    after = released.changed_at + timedelta(seconds=10)
    await _resurrect_rejected_order(halt_repo, pre_rejected, after)
    async with halt_repo.session() as session:
        await session.execute(
            update(Control)
            .where(
                Control.client_public_id == episode,
                Control.message_type == "live-halt-reset",
            )
            .values(
                payload=json.dumps(
                    {
                        "unresolved_orders": [],
                        "exposed_position_wallets": [],
                        "max_trade_command_id": int(
                            await session.scalar(
                                select(TradeCommand.id).where(
                                    TradeCommand.public_id == pre_rejected.public_id,
                                    TradeCommand.status == "accepted",
                                )
                            )
                            or 0
                        )
                        + 1,
                    }
                )
            )
        )
        await session.commit()
    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "pending"


async def test_released_halt_keeps_resurrected_rejected_command_filled_before_scan(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A pre-reset ``rejected`` command that turns ``accepted`` then ``filled`` stays visible.

    Given: A command falsely rejected before reset (absent from ``unresolved_orders``).
    When: After reset it is restored to ``accepted``, transitions to terminal ``filled``, and
        projects its first non-flat ``Position`` before the first protection scan runs.
    Then: ``read_halt_protection(..., active=False)`` keeps protection ``pending``.
    """
    pre_rejected = halt_order("late-rejected-filled", status="rejected")
    pre_rejected.terminal_at = pre_rejected.created_at
    await add_rows(halt_repo, pre_rejected)
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        latched_at = (await read_live_halt(session)).latched_at
    assert latched_at is not None
    async with halt_repo.session() as session:
        released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
        await session.commit()
    after = released.changed_at + timedelta(seconds=10)
    await _resurrect_rejected_order(halt_repo, pre_rejected, after)
    filled = halt_order("late-rejected-filled", status="filled")
    filled.public_id = pre_rejected.public_id
    filled.correlation_id = pre_rejected.correlation_id
    filled.created_at = pre_rejected.created_at
    filled.timestamp = after + timedelta(seconds=1)
    filled.terminal_at = filled.timestamp
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(
                TradeCommand.public_id == pre_rejected.public_id,
                TradeCommand.status == "accepted",
            )
            .values(known_to=filled.timestamp)
        )
        session.add(filled)
        await session.commit()
    await seed_position(halt_repo, 1.0)
    async with halt_repo.session() as session:
        await session.execute(update(Position).values(timestamp=filled.timestamp))
        await session.commit()
    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode, latched_at, active=False)
    assert protection.protective_cancels_state == "pending"


async def test_keeper_opening_scan_failure_never_skips_ordinary_halt_follow_up(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolate keeper opening scans so ordinary halt protection follow-ups still page.

    Given: A latched live halt episode and a failing ``unknown_live_keeper_openings_to_page``.
    When: ``LiveHaltPagingScanner.run_once`` runs.
    Then: Both the initial halt pages and the ordinary protection follow-up pages are emitted.
    """
    await seed_position(halt_repo, 1.0)
    episode = await _latch(halt_repo)
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=["user-b"]))
    monkeypatch.setattr(
        live_halt_paging,
        "unknown_live_keeper_openings_to_page",
        AsyncMock(side_effect=TimeoutError("keeper lookup failed")),
    )
    await scanner.run_once(datetime.now(UTC) + timedelta(minutes=5))
    emitted_keys = [str(call.args[0]["dedup_key"]) for call in emit.await_args_list]
    assert f"live_halt.{episode}.protection" in emitted_keys


async def test_stalled_keeper_paging_scan_never_delays_ordinary_protection_follow_ups(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Emit ordinary protection follow-ups before a genuinely stalled keeper scan times out.

    Given: A latched live halt episode with an open position and a keeper opening query that
        blocks indefinitely until cancelled.
    When: ``LiveHaltPagingScanner.run_once`` runs with ``_KEEPER_PAGING_TIMEOUT_SECONDS`` set
        to 50 ms.
    Then: Ordinary halt and protection follow-up pages emit BEFORE the keeper query starts
        stalling, and the scan finishes promptly within the bounded timeout.
    """
    monkeypatch.setattr(live_halt_paging, "_KEEPER_PAGING_TIMEOUT_SECONDS", 0.05)
    await seed_position(halt_repo, 1.0)
    episode = await _latch(halt_repo)
    timeline: list[str] = []

    async def traced_emit(payload: dict[str, object], _now: object = None) -> None:
        """Record each emitted dedup key in order."""
        timeline.append(str(payload["dedup_key"]))

    async def stalled_keeper_scan(*_args: object, **_kwargs: object) -> list[object]:
        """Record keeper scan entry and block indefinitely until timeout cancels it."""
        timeline.append("keeper_stalled")
        await asyncio.Event().wait()
        return []

    scanner = _scanner(halt_repo, monkeypatch, AsyncMock(side_effect=traced_emit))
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=["user-b"]))
    monkeypatch.setattr(
        live_halt_paging, "unknown_live_keeper_openings_to_page", stalled_keeper_scan
    )
    async with asyncio.timeout(2.0):
        await scanner.run_once(datetime.now(UTC) + timedelta(minutes=5))
    protection_key = f"live_halt.{episode}.protection"
    assert protection_key in timeline
    assert timeline.index(protection_key) < timeline.index("keeper_stalled")
