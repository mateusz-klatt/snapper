"""Exercise the durable stop and its reduction and cancellation rules."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_halt
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltOrder
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import LiveHaltSweepReport
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import live_halt_status
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import require_live_halt_admission
from snapper.application.trade.live_halt import require_live_halt_released
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.auth.dependencies import get_current_user
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LiveHaltActorKind
from snapper.core.live_halt_risk import live_halt_cancel_attempt
from snapper.core.live_halt_risk import live_halt_cancel_key
from snapper.core.live_halt_risk import strictly_reduces
from snapper.data.live_halt_store import LiveHaltEvidenceError
from snapper.data.live_halt_store import live_position_quantity
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.server import live_halt_routes
from snapper.server.dependencies import get_repository_dependency

_OWNER = LiveHaltActor("owner", "owner-id", "rest")
_SYSTEM = LiveHaltActor("system", "drawdown", "system")
_WALLET = str(uuid7())
_INSTRUMENT = str(uuid7())
_MARKET = "BTC-EUR"


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Use a scratch database containing only the tables the halt touches."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    tables = [
        model.__table__
        for model in (
            Control,
            Instrument,
            LiveHaltLatch,
            Position,
            Setting,
            Symbol,
            TradeCommand,
            VenueEvent,
        )
    ]
    try:
        async with repository.engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all, tables=tables)
        yield repository
    finally:
        await repository.engine.dispose()


async def _stop(
    repository: SQLAlchemyRepository, reason: str = "Operator stop"
) -> LiveHaltSweepReport:
    """Commit a stop through the caller-owned application entry point."""
    return await commit_live_halt_write(
        repository, partial(latch_live_halt, reason=reason, actor=_OWNER)
    )


def _order(
    client_id: str, *, exchange: str = "kraken", venue_id: str | None = None
) -> TradeCommand:
    """Build a working sell command for the cancellation or reduction evidence."""
    now = datetime.now(UTC)
    return TradeCommand(
        command_type="create",
        shard_key=f"{exchange}.{_MARKET}.live",
        wallet_public_id=_WALLET,
        exchange=exchange,
        instrument=_MARKET,
        mode="live",
        strategy_id="fixture",
        client_order_id=client_id,
        venue_client_id=client_id,
        side="sell",
        order_type="limit",
        quantity=1.0,
        price=10.0,
        status="accepted" if venue_id else "dispatched",
        created_at=now,
        exchange_order_id=venue_id,
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=now,
    )


async def _set_mode(
    repository: SQLAlchemyRepository, value: str, *, encrypted: bool = False
) -> None:
    """Set the independent live mode through the temporal writer."""
    async with repository.session() as session:
        await begin_scd2_write(session)
        await close_and_insert(
            session,
            Setting,
            [Setting.key == "live_trading_mode"],
            {
                "key": "live_trading_mode",
                "value": value,
                "category": "risk",
                "is_encrypted": encrypted,
                "session_id": str(uuid7()),
                "sequence_id": 1,
            },
            datetime.now(UTC),
        )
        await session.commit()


async def test_stop_sweeps_all_wallets_and_retries_only_terminal_cancels(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Retry a failed cancellation across wallets without duplicating pending cancels.

    Given: Two live orders on different wallets and a simulated order.
    When: Two concurrent stops commit and a venue cancel later fails.
    Then: Each live order receives one cancel and only the failed cancel gets a retry.
    """
    resting = _order("resting", venue_id="venue-1")
    unresolved = _order("unresolved", exchange="kraken_futures")
    unresolved.wallet_public_id = str(uuid7())
    async with halt_repo.session() as session:
        session.add_all((resting, unresolved, _order("paper", exchange="paper")))
        await session.commit()

    reports = await asyncio.gather(_stop(halt_repo, "First"), _stop(halt_repo, "Second"))
    first, repeated = sorted(reports, key=lambda report: report.already_latched)
    assert first.state == repeated.state
    assert {row.outcome for row in repeated.results} == {"pending"}
    cancels = {row.client_order_id: row for row in first.results}
    assert set(cancels) == {"resting", "unresolved"}
    assert cancels["resting"].cancel_status == "created"
    assert cancels["unresolved"].cancel_status == "awaiting_target"
    cancel_id = cancels["resting"].cancel_command_public_id
    assert cancel_id is not None
    await halt_repo.update_trade_command_status(
        cancel_id, "failed", datetime.now(UTC), str(uuid7()), 1, last_error="venue rejected cancel"
    )
    async with halt_repo.session() as session:
        status = await live_halt_status(session)
    assert [row.cancel_error for row in status.failed] == ["venue rejected cancel"]

    retry = await _stop(halt_repo)
    assert {(row.client_order_id, row.outcome, row.attempt) for row in retry.results} == {
        ("resting", "requested", 2),
        ("unresolved", "pending", 1),
    }


async def test_sweep_uses_attempt_number_and_durable_target(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Use the highest attempt even if recovery writes versions out of creation order.

    Given: Two cancels whose time order differs from attempt order and a malformed target.
    When: Status reconstructs the sweep.
    Then: The later attempt remains visible and the invalid target has no order to attach to.
    """
    target = _order("original")
    async with halt_repo.session() as session:
        session.add(target)
        await session.commit()
    stopped = await _stop(halt_repo)
    latch_id = stopped.state.latch_public_id
    assert latch_id is not None
    async with halt_repo.session() as session:
        early = _order("original")
        early.command_type = "cancel"
        early.supersedes_command_id = target.public_id
        early.created_at -= timedelta(minutes=2)
        early.idempotency_key = live_halt_cancel_key(latch_id, target.public_id, 2)
        dangling = _order("orphan")
        dangling.command_type = "cancel"
        dangling.idempotency_key = live_halt_cancel_key(latch_id, str(uuid7()), 1)
        session.add_all((early, dangling))
        await session.commit()
        status = await live_halt_status(session)
    assert [row.attempt for row in status.results] == [2]


async def test_owner_reset_keeps_mode_halted_and_preserves_version_history(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Require both an owner and halted mode before closing the current episode.

    Given: A system stop and a working order with a pending cancel.
    When: The owner resets in halted mode and stops again.
    Then: The complete history remains and the next episode issues a fresh cancel.
    """
    async with halt_repo.session() as session:
        session.add(_order("resting", venue_id="venue-id"))
        await session.commit()
    first = await commit_live_halt_write(
        halt_repo, partial(latch_live_halt, reason="Drawdown", actor=_SYSTEM)
    )
    reset = partial(reset_live_halt, reason="Reviewed evidence", actor=_OWNER)
    with pytest.raises(LiveHaltRequestError, match="Only the owner"):
        await commit_live_halt_write(
            halt_repo, partial(reset_live_halt, reason="Try", actor=_SYSTEM)
        )
    await _assert_mode_blocks_reset(halt_repo, reset)
    await _set_mode(halt_repo, "halted")
    released = await commit_live_halt_write(halt_repo, reset)
    assert not released.latched
    assert await halt_repo.get_active_setting_value("live_trading_mode") == ("halted", False)
    with pytest.raises(LiveHaltRequestError, match="not set"):
        await commit_live_halt_write(halt_repo, reset)
    second = await _stop(halt_repo)
    assert first.state.latch_public_id != second.state.latch_public_id
    assert second.results[0].outcome == "requested"
    await _assert_latch_history(halt_repo, released.changed_at)


async def _assert_mode_blocks_reset(
    repository: SQLAlchemyRepository, reset: partial[live_halt.LiveHaltState]
) -> None:
    """Check missing, enabled and encrypted mode evidence are refused."""
    with pytest.raises(LiveHaltRequestError, match="Set live_trading_mode to halted"):
        await commit_live_halt_write(repository, reset)
    for mode, encrypted in (("enabled", False), ("halted", True)):
        await _set_mode(repository, mode, encrypted=encrypted)
        with pytest.raises(LiveHaltRequestError, match="Set live_trading_mode to halted"):
            await commit_live_halt_write(repository, reset)


async def _assert_latch_history(
    repository: SQLAlchemyRepository, reset_time: datetime | None
) -> None:
    """Check close-and-insert history and persisted reset attribution."""
    async with repository.session() as session:
        versions = (await session.scalars(select(LiveHaltLatch).order_by(LiveHaltLatch.id))).all()
        audits = (await session.scalars(select(Control).order_by(Control.id))).all()
    assert [row.state for row in versions] == ["latched", "released", "latched"]
    assert len({row.public_id for row in versions}) == 1
    assert versions[0].known_to == reset_time
    assert versions[1].known_to == versions[2].timestamp
    assert versions[2].known_to == KNOWN_TO_MAX
    assert [row.message_type for row in audits] == [
        "live-halt-latch",
        "live-halt-reset",
        "live-halt-latch",
    ]
    assert json.loads(audits[1].payload or "{}") == {
        "actor": "owner-id",
        "actor_kind": "owner",
        "reason": "Reviewed evidence",
        "latch_public_id": versions[1].session_id,
        "released_latch_public_id": versions[0].session_id,
        "latched_at": versions[0].timestamp.isoformat(),
    }


async def test_sweep_failure_cannot_roll_back_halt(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Commit the latch despite a failed cancel savepoint.

    Given: A working live order and an error while querying its cancel evidence.
    When: The stop commits and the failure is resolved.
    Then: The latch survives, and status and repeat stop expose the missing cancel.
    """
    async with halt_repo.session() as session:
        session.add(_order("target"))
        await session.commit()
    with monkeypatch.context() as broken:
        broken.setattr(live_halt, "latch_cancel_commands", AsyncMock(side_effect=RuntimeError))
        report = await _stop(halt_repo)
    assert report.state.latched and report.sweep_error == "RuntimeError"
    async with halt_repo.session() as session:
        status = await live_halt_status(session)
        audit = (await session.scalars(select(Control))).one()
    assert [row.outcome for row in status.failed] == ["unrequested"]
    assert audit.outcome == "error" and audit.detail == "RuntimeError"
    assert (await _stop(halt_repo)).results[0].outcome == "requested"


async def _seed_position(repository: SQLAlchemyRepository, position: float) -> None:
    """Set durable instrument and position evidence independent of the order request."""
    symbol_id, session_id = str(uuid7()), str(uuid7())
    now = datetime.now(UTC) + timedelta(seconds=5)
    async with repository.session() as session:
        session.add_all(
            (
                Symbol(
                    public_id=symbol_id,
                    native_symbol=_MARKET,
                    base="BTC",
                    quote="EUR",
                    created_at=now,
                    timestamp=now,
                    session_id=session_id,
                    sequence_id=1,
                ),
                Instrument(
                    public_id=_INSTRUMENT,
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    timestamp=now,
                    session_id=session_id,
                    sequence_id=2,
                ),
                Position(
                    wallet_public_id=_WALLET,
                    instrument_public_id=_INSTRUMENT,
                    mode="live",
                    quantity=position,
                    realized_pnl=0,
                    timestamp=now,
                    session_id=session_id,
                    sequence_id=3,
                ),
            )
        )
        await session.commit()


async def test_latched_orders_only_reduce_and_never_oversell(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Allow only reductions that fit the signed position and all sibling orders.

    Given: A halt, a position, and another working sell on the same wallet.
    When: The latch evaluates buys, exits and the executor's stored order.
    Then: It refuses exposure increases and accepts a provably safe reduction.
    """
    await _seed_position(halt_repo, 2)
    async with halt_repo.session() as session:
        session.add(_order("sibling", venue_id="working"))
        await session.commit()
    order = LiveHaltOrder("kraken", _WALLET, "sell", 1, instrument_public_id=_INSTRUMENT)
    await require_live_halt_admission(halt_repo, replace(order, side="buy"))
    await require_live_halt_released(halt_repo)
    await _stop(halt_repo)
    await require_live_halt_admission(halt_repo, order)
    await require_live_halt_admission(
        halt_repo, replace(order, quantity=2, client_order_id="sibling")
    )
    await require_live_halt_admission(
        halt_repo, replace(order, instrument_public_id=None, native_instrument=_MARKET)
    )
    for refused in (
        replace(order, side="buy"),
        replace(order, side=None),
        replace(order, quantity=None),
        replace(order, quantity=1.01),
        replace(order, quantity=float("nan")),
        replace(order, wallet_public_id=None),
        replace(order, wallet_public_id=str(uuid7())),
        replace(order, instrument_public_id=None),
        replace(order, instrument_public_id=str(uuid7())),
    ):
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
            await require_live_halt_admission(halt_repo, refused)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
        await require_live_halt_released(halt_repo)


async def test_halt_read_errors_fail_closed_except_for_paper(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Disallow all live orders when the latch storage cannot be trusted.

    Given: A forced read error in latch storage.
    When: Executor, operator probe and paper orders ask for admission.
    Then: Both live paths fail closed and paper bypasses the latch.
    """
    broken = AsyncMock(side_effect=OSError)
    monkeypatch.setattr(live_halt, "open_latch_versions", broken)
    order = LiveHaltOrder("kraken", _WALLET, "sell", 1, instrument_public_id=_INSTRUMENT)
    await require_live_halt_admission(halt_repo, replace(order, exchange="paper"))
    broken.assert_not_awaited()
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_STATE_UNAVAILABLE):
        await require_live_halt_admission(halt_repo, order)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_STATE_UNAVAILABLE):
        await require_live_halt_released(halt_repo)


async def test_ambiguous_or_invalid_active_rows_are_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recognize ambiguous or malformed state even if storage constraints fail.

    Given: A damaged latch table with unknown or duplicate active versions.
    When: The active state is read.
    Then: Neither situation can be interpreted as a released latch.
    """
    invalid = LiveHaltLatch(state="invalid")
    read = AsyncMock(side_effect=[[invalid, invalid], [invalid]])
    monkeypatch.setattr(live_halt, "open_latch_versions", read)
    async with AsyncSession() as session:
        with pytest.raises(LiveHaltStateError, match="Several open"):
            await read_live_halt(session)
        with pytest.raises(LiveHaltStateError, match="Unknown live halt"):
            await read_live_halt(session)


@pytest.mark.parametrize(
    "reason, actor", [(" ", _OWNER), ("x" * 257, _OWNER), ("ok", replace(_OWNER, name=" "))]
)
async def test_invalid_requests_never_touch_the_database(reason: str, actor: LiveHaltActor) -> None:
    """Refuse malformed audit data before reserving a write.

    Given: An empty or oversized reason, or a missing actor.
    When: The service attempts to create a latch.
    Then: Validation refuses before touching the unbound session.
    """
    async with AsyncSession() as session:
        with pytest.raises(LiveHaltRequestError, match="must be"):
            await latch_live_halt(session, reason, actor)


async def test_unknown_actor_kind_is_refused() -> None:
    """Keep the actor taxonomy closed at the programmatic boundary.

    Given: A runtime actor value outside the typed vocabulary.
    When: The caller tries to set a halt.
    Then: Validation rejects it before opening a database transaction.
    """
    actor = replace(_OWNER, kind=cast(LiveHaltActorKind, "other"))
    async with AsyncSession() as session:
        with pytest.raises(LiveHaltRequestError, match="Unknown live halt actor kind"):
            await latch_live_halt(session, "reason", actor)


async def test_duplicate_position_evidence_cannot_prove_reduction() -> None:
    """Reject a duplicate open position rather than selecting one of the versions.

    Given: Two purportedly active quantities for one wallet and instrument.
    When: The store queries the signed position.
    Then: Neither quantity is treated as authoritative.
    """
    session = AsyncMock(spec=AsyncSession)
    session.scalars.return_value = MagicMock(all=MagicMock(return_value=[1.0, 2.0]))
    with pytest.raises(LiveHaltEvidenceError, match="ambiguous"):
        await live_position_quantity(session, _WALLET, _INSTRUMENT, ("kraken", _MARKET))


async def test_unprojected_fill_blocks_reduction(halt_repo: SQLAlchemyRepository) -> None:
    """Do not spend a position snapshot after another fill has arrived.

    Given: A long position and a new durable fill behind the position projection.
    When: A sell reaches the wallet-wide halt latch.
    Then: The risk gate refuses the sell until the durable fill is projected.
    """
    await _seed_position(halt_repo, 2)
    await _stop(halt_repo)
    order = LiveHaltOrder("kraken", _WALLET, "sell", 2, instrument_public_id=_INSTRUMENT)
    assert await require_live_halt_admission(halt_repo, order)
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add(
            VenueEvent(
                event_type="fill_observed",
                shard_key="kraken.BTC-EUR.live",
                exchange="kraken",
                instrument=_MARKET,
                mode="live",
                side="sell",
                fill_size=2.0,
                wallet_public_id=_WALLET,
                received_at=now,
                timestamp=now,
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
        await require_live_halt_admission(halt_repo, order)


async def test_missing_episode_identity_is_reported_as_sweep_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Avoid unidentified sweep commands when a latched version has corrupt provenance.

    Given: A latched row with its required time but no episode identity.
    When: A caller reads the cancel report.
    Then: The unsafe row produces a state error.
    """
    broken = LiveHaltLatch(state="latched", latched_at=datetime.now(UTC))
    monkeypatch.setattr(live_halt, "open_latch_versions", AsyncMock(return_value=[broken]))
    async with AsyncSession() as session:
        with pytest.raises(LiveHaltStateError, match="episode identity"):
            await live_halt_status(session)


def _rest_app(
    repository: SQLAlchemyRepository,
    principal: AuthPrincipal | None,
    monkeypatch: pytest.MonkeyPatch,
) -> FastAPI:
    """Mount the real owner dependencies and route handlers with an isolated repository."""
    app = FastAPI()
    app.include_router(live_halt_routes.router, prefix="/api")
    app.dependency_overrides[get_current_user] = lambda: principal
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    bootstrap = MagicMock(spec=BootstrapSettingsLoader, live_halt_owner_public_id=_OWNER.name)
    monkeypatch.setattr(live_halt_routes, "get_bootstrap_settings", lambda: bootstrap)
    return app


async def test_rest_owner_can_stop_and_reset(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use the owner API to stop, inspect and reset while preserving the independent mode.

    Given: The named owner is authenticated with configuration permission.
    When: The owner posts a stop, then resets while the system is halted.
    Then: Each response reflects the committed state, and malformed stops are refused.
    """
    principal = AuthPrincipal(username="owner", role=UserRole.ADMIN, user_public_id=_OWNER.name)
    app = _rest_app(halt_repo, principal, monkeypatch)
    await _set_mode(halt_repo, "halted")
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer test"},
    ) as client:
        status = await client.get("/api/live-halt/status")
        assert status.status_code == 200 and not status.json()["state"]["latched"]
        bad = await client.post("/api/live-halt/stop", json={"reason": " "})
        assert (
            bad.status_code == 422
            and bad.json()["detail"]["error_code"] == "live_halt_invalid_reason"
        )
        stop = await client.post("/api/live-halt/stop", json={"reason": "Stop now"})
        assert stop.status_code == 200 and stop.json()["state"]["latched"]
        reset = await client.post("/api/live-halt/reset", json={"reason": "Owner review"})
        assert reset.status_code == 200 and not reset.json()["latched"]
        repeated = await client.post("/api/live-halt/reset", json={"reason": "Already reset"})
        assert repeated.status_code == 409


@pytest.mark.parametrize(
    ("role", "public_id", "status_code"),
    [
        (None, "", 401),
        (UserRole.AI_DELEGATE, _OWNER.name, 403),
        (UserRole.ADMIN, "other-admin", 403),
    ],
)
async def test_rest_stop_and_reset_refuse_every_other_caller(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    role: UserRole | None,
    public_id: str,
    status_code: int,
) -> None:
    """Restrict the wallet-wide stop and reset to the configured owner identity.

    Given: An anonymous request, delegate, or administrator who is not the owner.
    When: The principal uses the owner endpoints.
    Then: Authentication or authorization refuses before the database is changed.
    """
    principal = (
        AuthPrincipal(username="test", role=role, user_public_id=public_id) if role else None
    )
    app = _rest_app(halt_repo, principal, monkeypatch)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer test"},
    ) as client:
        for action in ("stop", "reset"):
            response = await client.post(f"/api/live-halt/{action}", json={"reason": "Denied"})
            assert response.status_code == status_code
    async with halt_repo.session() as session:
        assert not (await read_live_halt(session)).latched


async def test_rest_reports_unavailable_latch(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Surface database unavailability consistently across the owner endpoints.

    Given: The owner is authenticated and latch storage cannot be read.
    When: The owner requests status, stop or reset.
    Then: Every route returns an unavailable state without leaking the underlying error.
    """
    principal = AuthPrincipal(username="owner", role=UserRole.ADMIN, user_public_id=_OWNER.name)
    app = _rest_app(halt_repo, principal, monkeypatch)
    monkeypatch.setattr(
        live_halt, "open_latch_versions", AsyncMock(side_effect=SQLAlchemyError("internal"))
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer test"},
    ) as client:
        status = await client.get("/api/live-halt/status")
        assert status.status_code == 503
        for action in ("stop", "reset"):
            response = await client.post(f"/api/live-halt/{action}", json={"reason": "Test"})
            assert response.status_code == 503
            assert response.json()["detail"]["error_code"] == LIVE_HALT_STATE_UNAVAILABLE


async def test_postgres_latch_lock_uses_already_reserved_session() -> None:
    """Acquire the cross-process latch lock inside the caller's PostgreSQL transaction.

    Given: A PostgreSQL session reserved by a drawdown caller.
    When: The latch writer takes its lock.
    Then: It keeps the caller's transaction and locks the shared latch identity.
    """
    session = AsyncMock(spec=AsyncSession)
    session.info = {"scd2_write_reserved": True}
    session.get_bind.return_value = MagicMock(dialect=MagicMock(name=None))
    session.get_bind.return_value.dialect.name = "postgresql"
    await live_halt._reserve_write(session)
    assert "pg_advisory_xact_lock" in str(session.execute.await_args.args[0])


@pytest.mark.parametrize(
    ("position", "side", "quantity", "working", "expected"),
    [
        ("-3", "buy", "1", "2", True),
        ("-3", "sell", "1", "0", False),
        ("3", "invalid", "1", "0", False),
        ("3", "sell", "0", "0", False),
        ("3", "sell", "1", "-1", False),
        ("NaN", "sell", "1", "0", False),
    ],
)
def test_signed_reduction_arithmetic(
    position: str, side: str, quantity: str, working: str, expected: bool
) -> None:
    """Honor inventory direction, available size and the validity of the evidence.

    Given: A signed position and sibling quantity.
    When: The reduction predicate evaluates the requested side and size.
    Then: Only a mathematically safe reduction passes.
    """
    assert (
        strictly_reduces(Decimal(position), side, Decimal(quantity), Decimal(working)) is expected
    )


@pytest.mark.parametrize("key", [None, "other:a:b:1", "live-halt:a:b:²", "live-halt:a:b:z"])
def test_cancel_attempt_parser_refuses_malformed_keys(key: str | None) -> None:
    """Ignore malformed attempt references.

    Given: A missing, foreign, or malformed key.
    When: The sweep reads the attempt counter.
    Then: The malformed value yields no attempt.
    """
    assert live_halt_cancel_attempt(key) is None
