"""Exercise the durable stop, the owner reset and their REST surface."""

import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltLatchResult
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import iso_time
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.auth.dependencies import get_current_user
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LiveHaltActorKind
from snapper.data import live_halt_store
from snapper.data.live_halt_store import read_fenced_live_halt
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.server import live_halt_routes
from snapper.server.dependencies import get_repository_dependency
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


async def _latch(repository: SQLAlchemyRepository, reason: str = "Drawdown") -> LiveHaltLatchResult:
    """Latch through the session-level contract an automatic trigger uses."""
    return await commit_live_halt_write(
        repository, partial(latch_live_halt, reason=reason, actor=SYSTEM_ACTOR)
    )


async def _reset(
    repository: SQLAlchemyRepository,
    episode_id: str | None,
    actor: LiveHaltActor = OWNER_ACTOR,
) -> LiveHaltState:
    """Reset one episode and commit."""
    return await commit_live_halt_write(
        repository,
        partial(reset_live_halt, reason="Reviewed", actor=actor, episode_id=str(episode_id)),
    )


async def _state(repository: SQLAlchemyRepository) -> LiveHaltState:
    """Read the committed latch."""
    async with repository.session() as session:
        return await read_live_halt(session)


async def test_latch_belongs_to_the_callers_transaction(halt_repo: SQLAlchemyRepository) -> None:
    """Let a trigger decide when the stop commits, and never sweep inside its transaction.

    Given: A working live order and a drawdown trigger that owns its session.
    When: It latches, rolls back, then latches again and commits.
    Then: Only the committed call stops trading, and it writes no cancel itself.
    """
    await add_rows(halt_repo, halt_order("resting"))
    async with halt_repo.session() as session:
        assert (await latch_live_halt(session, "Drawdown", SYSTEM_ACTOR)).state.latched
        await session.rollback()
    assert not (await _state(halt_repo)).latched
    result = await _latch(halt_repo)
    assert not result.already_latched
    assert await _state(halt_repo) == result.state
    async with halt_repo.session() as session:
        commands = (await session.scalars(select(TradeCommand))).all()
    assert [row.command_type for row in commands] == ["create"]


async def test_repeated_latch_keeps_the_episode(halt_repo: SQLAlchemyRepository) -> None:
    """Record a second stop without replacing the first.

    Given: A latched halt.
    When: Another actor latches again.
    Then: Episode, reason and actor stay, and both requests are audited.
    """
    first = await _latch(halt_repo, "First")
    second = await _latch(halt_repo, "Second")
    assert second.already_latched and second.state == first.state
    async with halt_repo.session() as session:
        audits = (await session.scalars(select(Control).order_by(Control.id))).all()
    documents = [json.loads(row.payload or "{}") for row in audits]
    assert [d["reason"] for d in documents] == ["First", "Second"]
    assert [d["already_latched"] for d in documents] == [False, True]


async def test_reset_needs_owner_episode_and_halted_mode(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Release only the reviewed episode, only for the owner, only while halted.

    Given: A system stop.
    When: Other actors, a wrong episode and every other mode try, then the owner resets.
    Then: Only the last one works, and the history and mode stay intact.
    """
    first = (await _latch(halt_repo)).state
    for actor in (SYSTEM_ACTOR, LiveHaltActor("operator", "desk", "cli")):
        with pytest.raises(LiveHaltRequestError, match="Only the owner"):
            await _reset(halt_repo, first.episode_id, actor)
    for mode in (None, ("enabled", False), ("halted", True)):
        if mode is not None:
            await set_live_mode(halt_repo, mode[0], encrypted=mode[1])
        with pytest.raises(LiveHaltRequestError, match="Set live_trading_mode to halted"):
            await _reset(halt_repo, first.episode_id)
    await set_live_mode(halt_repo, "halted")
    released = await _reset(halt_repo, first.episode_id)
    assert not released.latched and released.episode_id == first.episode_id
    assert await halt_repo.get_active_setting_value("live_trading_mode") == ("halted", False)
    with pytest.raises(LiveHaltRequestError, match="not set"):
        await _reset(halt_repo, first.episode_id)
    async with halt_repo.session() as session:
        versions = (await session.scalars(select(LiveHaltLatch).order_by(LiveHaltLatch.id))).all()
        audits = (await session.scalars(select(Control).order_by(Control.id))).all()
    assert [row.state for row in versions] == ["released", "latched", "released"]
    assert len({row.public_id for row in versions}) == 1
    assert versions[1].known_to == versions[2].timestamp
    assert versions[2].known_to == KNOWN_TO_MAX
    assert [row.message_type for row in audits] == ["live-halt-latch", "live-halt-reset"]
    assert json.loads(audits[1].payload or "{}") == {
        "actor": "owner-id",
        "actor_kind": "owner",
        "reason": "Reviewed",
        "episode_id": first.episode_id,
        "latched_at": iso_time(first.latched_at),
        "override_unresolved": False,
        "released_anchor_ids": [],
        "unresolved_orders": [],
        "exposed_position_wallets": [],
        "max_trade_command_id": 0,
    }


async def test_stale_reset_never_clears_a_newer_stop(halt_repo: SQLAlchemyRepository) -> None:
    """Refuse a reset prepared for an episode that has since been replaced.

    Given: An owner who read episode one, which was then reset and stopped again.
    When: The owner's first reset request finally arrives.
    Then: It is refused and the newer stop stays set.
    """
    await set_live_mode(halt_repo, "halted")
    reviewed = (await _latch(halt_repo)).state
    await _reset(halt_repo, reviewed.episode_id)
    newer = (await _latch(halt_repo, "New drawdown")).state
    assert newer.episode_id != reviewed.episode_id
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reset(halt_repo, reviewed.episode_id)
    assert refused.value.code == "live_halt_episode_mismatch"
    assert await _state(halt_repo) == newer


async def test_stop_repairs_a_missing_latch(halt_repo: SQLAlchemyRepository) -> None:
    """Stop live trading even when the latch row was lost, and still sweep.

    Given: An empty latch table, which reads as unavailable, and a working order.
    When: The owner stops live trading.
    Then: A new latched episode exists and the order has its cancel.
    """
    await add_rows(halt_repo, halt_order("resting"))
    async with halt_repo.session() as session:
        await session.execute(delete(LiveHaltLatch))
        await session.commit()
    with pytest.raises(LiveHaltStateError, match="found 0"):
        await _state(halt_repo)
    report = await stop(halt_repo)
    assert report.state.latched and not report.already_latched
    assert [row.outcome for row in report.results] == ["requested"]


async def test_ambiguous_or_invalid_rows_are_unreadable(monkeypatch: pytest.MonkeyPatch) -> None:
    """Recognize a damaged latch even if storage constraints fail.

    Given: Duplicate, unknown and incomplete open versions.
    When: The state is read.
    Then: None of them reads as released.
    """
    invalid = LiveHaltLatch(state="invalid")
    incomplete = LiveHaltLatch(state="latched", latched_at=datetime.now(UTC))
    read = AsyncMock(side_effect=[[invalid, invalid], [invalid], [incomplete]])
    monkeypatch.setattr(live_halt_store, "open_latch_versions", read)
    async with AsyncSession() as session:
        for message in ("found 2", "Unknown live halt", "episode identity"):
            with pytest.raises(LiveHaltStateError, match=message):
                await read_live_halt(session)


@pytest.mark.parametrize(
    ("reason", "actor"),
    [
        (" ", OWNER_ACTOR),
        ("x" * 257, OWNER_ACTOR),
        ("ok", replace(OWNER_ACTOR, name=" ")),
        ("ok", replace(OWNER_ACTOR, kind=cast(LiveHaltActorKind, "other"))),
    ],
)
async def test_invalid_requests_never_touch_the_database(reason: str, actor: LiveHaltActor) -> None:
    """Refuse malformed audit data before reserving a write.

    Given: An empty or oversized reason, or an unusable actor.
    When: The caller latches.
    Then: Validation refuses before touching the unbound session.
    """
    async with AsyncSession() as session:
        with pytest.raises(LiveHaltRequestError):
            await latch_live_halt(session, reason, actor)


async def test_postgres_claims_and_stops_exclude_each_other(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pair the writer's exclusive advisory lock with the claim's shared one.

    Given: Reserved PostgreSQL sessions of a stop and a send claim.
    When: Each takes its lock.
    Then: Both lock the same identity, exclusively and shared.
    """
    session = AsyncMock(spec=AsyncSession, info={"scd2_write_reserved": True})
    session.get_bind = MagicMock()
    session.get_bind.return_value.dialect.name = "postgresql"
    monkeypatch.setattr(live_halt_store, "read_live_halt", AsyncMock())
    await reserve_live_halt_write(session)
    await read_fenced_live_halt(session)
    statements = [str(call.args[0]) for call in session.execute.await_args_list]
    assert statements == [
        "SELECT pg_advisory_xact_lock(hashtext('snapper.live_halt'))",
        "SELECT pg_advisory_xact_lock_shared(hashtext('snapper.live_halt'))",
    ]


@pytest.mark.parametrize(
    "import_order",
    [
        "import snapper.data.repository, snapper.application.trade.live_halt",
        "import snapper.application.trade.live_halt, snapper.data.repository",
    ],
)
def test_repository_and_live_halt_import_orders_are_cycle_free(import_order: str) -> None:
    """Allow importing ``repository`` and ``live_halt`` in either order without cycles.

    Given: Top-level imports in both ``snapper.data.repository`` and
        ``snapper.application.trade.live_halt``.
    When: A fresh Python interpreter imports the two modules in either order.
    Then: Both import sequences complete cleanly with exit status 0.
    """
    src_root = str(Path(__file__).resolve().parents[3] / "src")
    proc = subprocess.run(
        [sys.executable, "-c", import_order],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTHONPATH": src_root},
    )
    assert proc.returncode == 0, proc.stderr


def _client(
    repository: SQLAlchemyRepository, principal: AuthPrincipal | None, *, bearer: bool = True
) -> AsyncClient:
    """Serve the real routes, permission checks and CSRF check for one principal."""
    app = FastAPI()
    app.include_router(live_halt_routes.router, prefix="/api")
    app.dependency_overrides[get_current_user] = lambda: principal
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    return AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer test"} if bearer else {},
    )


_OWNER = AuthPrincipal(username="owner", role=UserRole.ADMIN, user_public_id="owner-id")


async def test_rest_owner_stops_reviews_and_resets(halt_repo: SQLAlchemyRepository) -> None:
    """Carry the episode from status into the reset.

    Given: An administrator and a halted mode.
    When: The owner stops, resets with a wrong episode, then with the one from status.
    Then: Each response reflects the committed state and refusals carry stable codes.
    """
    await set_live_mode(halt_repo, "halted")
    async with _client(halt_repo, _OWNER) as client:
        status = await client.get("/api/live-halt/status")
        assert status.status_code == 200 and not status.json()["state"]["latched"]
        blank = await client.post("/api/live-halt/stop", json={"reason": " "})
        assert blank.status_code == 422
        assert blank.json()["detail"]["error_code"] == "live_halt_invalid_reason"
        stopped = await client.post("/api/live-halt/stop", json={"reason": "Stop now"})
        assert stopped.status_code == 200 and stopped.json()["state"]["latched"]
        body = {"reason": "Owner review"}
        assert (await client.post("/api/live-halt/reset", json=body)).status_code == 422
        stale = body | {"episode_id": "00000000-0000-7000-8000-000000000001"}
        refused = await client.post("/api/live-halt/reset", json=stale)
        assert refused.status_code == 409
        assert refused.json()["detail"]["error_code"] == "live_halt_episode_mismatch"
        episode = (await client.get("/api/live-halt/status")).json()["state"]["episode_id"]
        reset = await client.post("/api/live-halt/reset", json=body | {"episode_id": episode})
        assert reset.status_code == 200 and not reset.json()["latched"]


async def test_rest_override_audits_unresolved_targets(halt_repo: SQLAlchemyRepository) -> None:
    """Never release a working target without explicit acknowledgment in the audit.

    Given: A working order still awaits cancellation.
    When: The owner requests a reset with and without an override.
    Then: Only the override succeeds and the audit identifies the order.
    """
    await set_live_mode(halt_repo, "halted")
    order = halt_order("unresolved")
    await add_rows(halt_repo, order)
    episode = (await stop(halt_repo)).state.episode_id
    body = {"reason": "Manual review", "episode_id": episode}
    async with _client(halt_repo, _OWNER) as client:
        refused = await client.post("/api/live-halt/reset", json=body)
        assert refused.status_code == 409
        assert refused.json()["detail"]["error_code"] == "live_halt_unresolved_orders"
        assert (await _state(halt_repo)).latched
        reset = await client.post("/api/live-halt/reset", json=body | {"override_unresolved": True})
        assert reset.status_code == 200
    async with halt_repo.session() as session:
        payload = await session.scalar(
            select(Control.payload).where(Control.message_type == "live-halt-reset")
        )
    audit = json.loads(payload or "{}")
    assert audit["override_unresolved"] is True
    assert audit["unresolved_orders"] == [order.public_id]


def _principal(role: UserRole, *permissions: Permission) -> AuthPrincipal:
    """Build a principal, narrowed to the given permissions when any are named."""
    return AuthPrincipal(
        username="caller",
        role=role,
        user_public_id="caller-id",
        permissions=[p.value for p in permissions] or None,
    )


@pytest.mark.parametrize(
    ("principal", "stop_status", "reset_status"),
    [
        (None, 401, 401),
        *((_principal(role), 403, 403) for role in UserRole if role != UserRole.ADMIN),
        (_principal(UserRole.ADMIN, Permission.READ_ORDERS), 403, 403),
        (_principal(UserRole.ADMIN, Permission.STOP_LIVE_TRADING), 200, 403),
        (_principal(UserRole.AI_DELEGATE, Permission.RESET_LIVE_HALT), 403, 403),
    ],
)
async def test_rest_enforces_the_dedicated_permissions(
    halt_repo: SQLAlchemyRepository,
    principal: AuthPrincipal | None,
    stop_status: int,
    reset_status: int,
) -> None:
    """Gate stop, status and reset by permission alone.

    Given: Anonymous callers, every role, and tokens narrowed or forged to one permission.
    When: Each calls status, stop and reset.
    Then: Only an effective permission passes, and nothing else changes the latch.
    """
    reset = {"reason": "x", "episode_id": "00000000-0000-7000-8000-000000000001"}
    async with _client(halt_repo, principal) as client:
        assert (await client.get("/api/live-halt/status")).status_code == stop_status
        assert (await client.post("/api/live-halt/reset", json=reset)).status_code == reset_status
        stopped = await client.post("/api/live-halt/stop", json={"reason": "x"})
        assert stopped.status_code == stop_status
    assert (await _state(halt_repo)).latched is (stop_status == 200)


async def test_rest_requires_csrf_for_browser_sessions(halt_repo: SQLAlchemyRepository) -> None:
    """Refuse a cross-site stop or reset that carries only the session cookie.

    Given: An administrator without a bearer header or CSRF token.
    When: Stop and reset are posted.
    Then: Both are refused.
    """
    reset = {"reason": "x", "episode_id": "00000000-0000-7000-8000-000000000001"}
    async with _client(halt_repo, _OWNER, bearer=False) as client:
        client.cookies.set("access_token", "session")
        assert (await client.post("/api/live-halt/stop", json={"reason": "x"})).status_code == 403
        assert (await client.post("/api/live-halt/reset", json=reset)).status_code == 403
    assert not (await _state(halt_repo)).latched


@pytest.mark.parametrize(
    "principal",
    [
        _OWNER.model_copy(update={"is_active": False}),
        _OWNER.model_copy(update={"delegate_public_id": "delegate-id"}),
    ],
)
async def test_rest_reset_requires_active_human(
    halt_repo: SQLAlchemyRepository, principal: AuthPrincipal
) -> None:
    """Keep human-only reset authority when a reset can close orphaned budgets.

    Given a valid administrator grant attached to an inactive or delegated principal,
    When the principal calls the reset endpoint for a reviewed episode,
    Then REST refuses the request and preserves the latch.
    """
    episode = (await _latch(halt_repo)).state.episode_id
    async with _client(halt_repo, principal) as client:
        response = await client.post(
            "/api/live-halt/reset", json={"reason": "review", "episode_id": episode}
        )
    assert response.status_code == 403
    assert (await _state(halt_repo)).latched


async def test_rest_reports_unavailable_latch(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Surface a storage failure without its internals.

    Given: Latch storage that cannot be read.
    When: The owner requests status, stop or reset.
    Then: Every route answers 503 with the stable code.
    """
    broken = AsyncMock(side_effect=SQLAlchemyError("internal"))
    monkeypatch.setattr(live_halt_store, "open_latch_versions", broken)
    reset = {"reason": "x", "episode_id": "00000000-0000-7000-8000-000000000001"}
    async with _client(halt_repo, _OWNER) as client:
        for response in (
            await client.get("/api/live-halt/status"),
            await client.post("/api/live-halt/stop", json={"reason": "x"}),
            await client.post("/api/live-halt/reset", json=reset),
        ):
            assert response.status_code == 503
            assert response.json()["detail"]["error_code"] == LIVE_HALT_STATE_UNAVAILABLE
            assert "internal" not in response.text
