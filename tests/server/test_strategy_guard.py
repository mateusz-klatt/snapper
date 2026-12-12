"""Exercise live strategy control and its audit against real temporal rows."""

import importlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from sqlalchemy import select

from snapper.application.notify.portfolio_drift_recovery import PortfolioDriftRecoveryScanner
from snapper.application.notify.routing import allows_device_alert
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.notify.strategy_guard_watch import StrategyGuardWatch
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.strategy_guard import guarded_parameters
from snapper.application.process_manager.strategy_guard import resolve_guarded_lot
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository_types import DeviceAlertPrefRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import HeartbeatData
from snapper.server import process_routes
from tests.data.test_strategy_inventory import _Ledger
from tests.server.test_process_routes import _operator_principal

_TEMPLATE = "strategy_heartbeat_consult_live_btc_eur_1h"


@dataclass
class GuardCase:
    """A disabled, fully scoped clone with one reviewed buy."""

    repo: SQLAlchemyRepository
    factory: ProcessLauncherService
    ledger: _Ledger
    client: AsyncClient
    params: JsonObject

    async def audit(self) -> list[Control]:
        """Read only the dedicated operator evidence."""
        async with self.repo.session() as session:
            return list(
                await session.scalars(
                    select(Control).where(Control.message_type == "live-strategy-override")
                )
            )


@pytest.fixture
async def guarded(tmp_path: Path) -> AsyncIterator[GuardCase]:
    """Mount the real process router over the isolated ledger."""
    importlib.import_module("snapper.strategies.heartbeat_consult_live")
    url = f"sqlite+aiosqlite:///{tmp_path / 'guard.db'}"
    repo = get_repository(url)
    assert isinstance(repo, SQLAlchemyRepository)
    await repo.create_all()
    factory = ProcessLauncherService(MagicMock(spec=AppSettings, db_url=url))
    ledger = _Ledger(repo)
    await ledger.fill(await ledger.instrument("BTC-EUR"), strategy=ledger.scope.strategy_public_id)
    params: JsonObject = {
        "name": "btc",
        "exchange": "kraken",
        "inputs": [],
        "outputs": ["BTC-EUR"],
        "wallet_public_id": ledger.scope.wallet_public_id,
        "operator_public_id": str(uuid7()),
        "order_base_qty": 0.0004,
        "max_order_base_qty": 0.0004,
        "params": {"ai_review_strategy_public_id": ledger.scope.strategy_public_id},
    }
    config = {
        "enabled": False,
        "class": "a.B",
        "method": "start",
        "role": "strategy",
        "template": _TEMPLATE,
        "parameters": params,
    }
    async with repo.session() as session:
        session.add(
            Setting(
                key="process_clone",
                value=json.dumps(config),
                category="process",
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=datetime.now(UTC),
            )
        )
        await session.commit()
    app = FastAPI()
    app.include_router(process_routes.router)
    app.state.rest_tracker = SequenceTracker()
    app.dependency_overrides[require_authentication] = lambda: _operator_principal()
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[process_routes.get_process_factory] = lambda: factory
    app.dependency_overrides[process_routes.get_repository_for_processes] = lambda: repo
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            yield GuardCase(repo, factory, ledger, client, params)
    finally:
        await repo.engine.dispose()


def _body(kind: str, payload: JsonObject) -> JsonObject:
    """Build a process command envelope."""
    return {
        "type": f"process_{kind}_request",
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "public_id": str(uuid7()),
        "timestamp": datetime.now(UTC).isoformat(),
        "payload": payload,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["disable", "stop", "scope"])
async def test_refusal_then_audited_override(guarded: GuardCase, action: str) -> None:
    """Protect an owned lot through each operator endpoint.

    Given: A disabled strategy clone still owns its buy.
    When: An operator tries an unsafe change twice, explicitly overriding only the second.
    Then: The first conflicts without side effects and the second records the old scope.
    """
    path = "/processes/clone"
    with patch.object(process_routes, "_enforce_strategy_scope", AsyncMock()):
        for override in (False, True):
            flag = {"override_live_guard": override}
            if action == "stop":
                result = await guarded.client.post(path + "/stop", params=flag)
            elif action == "scope":
                result = await guarded.client.patch(
                    path + "/config",
                    json=_body("config_scope", {"wallet_public_id": str(uuid7()), **flag}),
                )
            else:
                result = await guarded.client.patch(
                    path + "/desired-state", json=_body("desired_state", {"action": action, **flag})
                )
            if not override:
                assert result.status_code == 409, result.text
                assert result.json()["detail"]["code"] == "live_strategy_exposed"
                assert "close" in result.json()["detail"]["message"].lower()
                assert await guarded.audit() == []
            else:
                assert result.status_code == 200, result.text
    (row,) = await guarded.audit()
    assert row.timestamp and row.transport == "rest" and row.payload
    evidence = json.loads(row.payload)
    assert evidence["operator"] == "alice"
    assert evidence["action"] == action and evidence["process"] == "clone"
    assert evidence["wallet_public_id"] == guarded.ledger.scope.wallet_public_id
    assert evidence["owned"] == "0.0004" and evidence["instrument"] == "BTC-EUR"
    assert evidence["strategy_public_id"] == guarded.ledger.scope.strategy_public_id
    assert await guarded.factory.get_process_configs()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("outputs", ["ETH-EUR"]),
        ("exchange", "paper"),
        ("order_base_qty", 0.0002),
        ("wallet_public_id", "01960a7e-2c1a-7c00-8000-000000000000"),
    ],
)
async def test_scope_writer_checks_old_lot(guarded: GuardCase, key: str, value: object) -> None:
    """Check the locked old version even on a direct parameters replacement.

    Given: A held lot and a replacement targeting a different scope.
    When: The writer attempts to replace the parameters.
    Then: It refuses before the old scope is lost.
    """
    writer = guarded.factory.update_process_config_parameters
    params = {**guarded.params, key: value}
    with pytest.raises(ValueError, match="close"):
        await writer(name="clone", parameters=params, updated_by="alice")
    await writer(name="clone", parameters=params, updated_by="alice", override_live_guard=True)
    assert len(await guarded.audit()) == 1


@pytest.mark.asyncio
async def test_read_failure_and_restart(guarded: GuardCase) -> None:
    """Distinguish unreadable ownership from zero.

    Given: The inventory query fails.
    When: Restart, shutdown, disable and forced disable run.
    Then: Only disable requires an override, which records unknown exposure.
    """
    with patch(
        "snapper.application.process_manager.strategy_guard.load_open_owned_quantity",
        side_effect=TimeoutError,
    ) as read:
        await guarded.factory.update_process_config(
            name="clone", restart_nonce="new", updated_by="alice"
        )
        process = MagicMock(stop=AsyncMock())
        guarded.factory.started_processes["clone"] = process
        guarded.factory.process_roles["clone"] = ProcessRoleEnum.STRATEGY
        guarded.factory.process_lifecycles["clone"] = ProcessLifecycleEnum.LONG_RUNNING
        await guarded.factory.stop_all_processes()
        process.stop.assert_awaited_once()
        read.assert_not_called()
        response = await guarded.client.patch(
            "/processes/clone/desired-state", json=_body("desired_state", {"action": "disable"})
        )
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "live_strategy_ownership_unavailable"
        await guarded.factory.update_process_config(
            name="clone", enabled=False, updated_by="alice", override_live_guard=True
        )
    (row,) = await guarded.audit()
    assert row.payload
    assert json.loads(row.payload)["owned"] is None


@pytest.mark.asyncio
async def test_guard_page_and_recovery(guarded: GuardCase) -> None:
    """Page a disabled clone during quiet hours and recognize a recovery.

    Given: Its runtime heartbeat name differs from the process name.
    When: Five minutes elapse, a beat arrives and another five minutes elapse.
    Then: Both episodes page and early scans do not.
    """
    now = datetime.now(UTC)
    admin = str(uuid7())
    sidecar = NotifySidecar(MagicMock(), guarded.repo, None, "", SequenceTracker(), MagicMock())
    scan = sidecar._portfolio_drift_recovery_scanner.run_once

    async def beat(at: datetime) -> None:
        """Deliver an actual frame to the rule registry."""
        data = HeartbeatData(
            session_id=str(uuid7()),
            public_id=str(uuid7()),
            sequence_id=1,
            timestamp=at,
            component="strategy.btc",
            meta={"exit_guard": guarded.ledger.scope.heartbeat_key},
            sequence=1,
            status="healthy",
            lag_ms=0,
        )
        await sidecar._dispatch("system.heartbeats.strategy.btc", data.to_json().encode(), at)

    with (
        patch.object(guarded.repo, "list_users_with_permission", AsyncMock(return_value=[admin])),
        patch.object(sidecar, "_publish_alert_event_frame", AsyncMock()) as publish,
    ):
        await scan(now)
        await beat(now + timedelta(seconds=30))
        await scan(now + timedelta(seconds=329))
        publish.assert_not_awaited()
        await scan(now + timedelta(seconds=330))
        publish.assert_awaited_once()
        assert publish.await_args is not None
        event = publish.await_args.args[0]
        assert event["alert_type"] == "critical_system_error"
        assert event["is_safety_critical"] and "BTC-EUR" in event["body"]
        pref = cast(
            DeviceAlertPrefRow,
            {
                "device_public_id": "d",
                "operator_public_id": None,
                "wallet_public_id": None,
                "alert_type": "critical_system_error",
                "enabled": True,
                "min_priority": "low",
                "quiet_hours_start_min": 0,
                "quiet_hours_end_min": 1439,
                "timezone": "UTC",
                "mute_until": None,
            },
        )
        assert allows_device_alert("d", event, [pref], [], now.replace(hour=12))
        await scan(now + timedelta(seconds=331))
        publish.assert_awaited_once()
        recovered = now + timedelta(days=1, minutes=1)
        await beat(recovered)
        await scan(recovered)
        await scan(recovered + timedelta(minutes=5))
        assert publish.await_count == 2


@pytest.mark.asyncio
async def test_never_seen_and_unreadable(guarded: GuardCase) -> None:
    """Never assume that missing inventory is flat.

    Given: No heartbeat has been observed since notification startup.
    When: Five minutes pass and the inventory read fails then recovers.
    Then: Operators get an explicit diagnostic and the held lot still pages.
    """
    watch = StrategyGuardWatch()
    now = datetime.now(UTC)
    with patch.object(
        guarded.repo, "list_users_with_permission", AsyncMock(return_value=[str(uuid7())])
    ):
        assert await watch.scan(guarded.repo, now) == []
        later = now + timedelta(minutes=5)
        with patch(
            "snapper.application.process_manager.strategy_guard.load_open_owned_quantity",
            side_effect=TimeoutError,
        ):
            (error,) = await watch.scan(guarded.repo, later)
            assert "unavailable" in error["body"]
        (page,) = await watch.scan(guarded.repo, later)
        assert page["is_safety_critical"]
        await guarded.ledger.fill(await guarded.ledger.instrument("BTC-USD"), "sell")
        assert await watch.scan(guarded.repo, later) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("quantity", "working", "blocked"),
    [("0.000004", False, False), ("0", True, True), ("0.0004", True, True)],
)
async def test_order_and_dust(
    guarded: GuardCase, quantity: str, working: bool, blocked: bool
) -> None:
    """Respect the strategy's dust boundary and its own working orders.

    Given: An order and a recorded quantity.
    When: A disable is requested with and without a working order.
    Then: Either a working order or more than dust protects the process.
    """
    ledger = guarded.ledger
    ledger.order_status = "partially_filled"
    async with guarded.repo.session() as session:
        instrument = (await session.scalars(select(Instrument.public_id))).one()
    await ledger.fill(
        instrument, strategy=ledger.scope.strategy_public_id if working else str(uuid7())
    )
    with patch(
        "snapper.application.process_manager.strategy_guard.load_open_owned_quantity",
        return_value=Decimal(quantity),
    ):
        result = await guarded.client.patch(
            "/processes/clone/desired-state", json=_body("desired_state", {"action": "disable"})
        )
        assert result.status_code == (409 if blocked else 200)
        if blocked:
            await guarded.factory.update_process_config(
                name="clone", enabled=False, updated_by="alice", override_live_guard=True
            )
            (row,) = await guarded.audit()
            assert row.payload and json.loads(row.payload)["working_orders"] == ["cid-2"]


@pytest.mark.asyncio
async def test_paper_and_unscoped_templates(guarded: GuardCase) -> None:
    """Leave paper and unconfigured templates alone.

    Given: A disabled template without any scope, a paper strategy and a core process.
    When: The sidecar scans past five minutes.
    Then: None needs a live inventory query or page.
    """
    now = datetime.now(UTC)
    watch = StrategyGuardWatch()
    watch.observe("executor", "btc", now)
    configs: dict[str, JsonObject] = {
        "paper": {"template": _TEMPLATE, "parameters": {"exchange": "paper"}},
        _TEMPLATE: {
            "enabled": False,
            "parameters": {"exchange": "kraken", "operator_public_id": "", "wallet_public_id": ""},
        },
        "core": {"class": "a.B", "parameters": {}},
    }
    with patch(
        "snapper.application.notify.strategy_guard_watch.read_current_process_configs",
        return_value=configs,
    ):
        assert not await watch.scan(guarded.repo, now)
        assert not await watch.scan(guarded.repo, now + timedelta(days=1))
    assert guarded_parameters("paper", configs["paper"]) is None
    assert guarded_parameters(_TEMPLATE, {"parameters": None}) == {}
    await guarded.factory.update_process_config_parameters(
        name="clone",
        parameters={**guarded.params, "max_order_base_qty": 0.0005},
        updated_by="alice",
    )
    assert await guarded.audit() == []


@pytest.mark.asyncio
async def test_failed_checks_are_visible_and_isolated(guarded: GuardCase) -> None:
    """Fail closed for corrupt ownership inputs and surface scan failures.

    Given: Missing identity, a catalogue failure or an unavailable notification database.
    When: The ownership reader and notification pass run.
    Then: Invalid identity fails, failed reads page and unrelated scans still run.
    """
    config: JsonObject = {
        "class": "a.B",
        "role": "strategy",
        "template": _TEMPLATE,
        "parameters": {**guarded.params, "params": {}},
    }
    with pytest.raises(ValueError, match="identity"):
        await resolve_guarded_lot(guarded.repo, "clone", config)
    with (
        patch(
            "snapper.application.notify.strategy_guard_watch.read_current_process_configs",
            side_effect=TimeoutError,
        ),
        patch.object(guarded.repo, "list_users_with_permission", AsyncMock(return_value=["admin"])),
    ):
        (row,) = await StrategyGuardWatch().scan(guarded.repo, datetime.now(UTC))
        assert "catalogue unavailable" in row["body"]
    scanner = PortfolioDriftRecoveryScanner(
        repo=guarded.repo,
        emit_alert_row=AsyncMock(),
        strategy_scan=AsyncMock(side_effect=TimeoutError),
    )
    with patch.object(
        guarded.repo, "list_open_portfolio_drift_episodes", AsyncMock(return_value=[])
    ) as drift:
        await scanner.run_once()
        drift.assert_awaited_once()


@pytest.mark.asyncio
async def test_stop_requires_current_strategy_config(guarded: GuardCase) -> None:
    """Keep the guard running when the launcher has no persisted scope to check.

    Given: The launcher tracks a strategy missing from the current catalogue.
    When: An operator tries to stop it.
    Then: The request fails before the process is stopped.
    """
    process = MagicMock(stop=AsyncMock())
    guarded.factory.started_processes["missing"] = process
    guarded.factory.process_roles["missing"] = ProcessRoleEnum.STRATEGY
    response = await guarded.client.post("/processes/missing/stop")
    assert response.status_code == 404
    process.stop.assert_not_awaited()


@pytest.mark.asyncio
async def test_audit_rollback(guarded: GuardCase) -> None:
    """Keep the original version when the edit or audit fails.

    Given: A held lot and an explicit override.
    When: The replacement is invalid or the audit fails.
    Then: Neither a misleading audit nor a disable is committed.
    """
    with pytest.raises(ValueError):
        await guarded.factory.update_process_config_parameters(
            name="clone",
            parameters={**guarded.params, "order_base_qty": 1},
            updated_by="alice",
            override_live_guard=True,
        )
    assert not await guarded.audit()
    with patch("snapper.application.process_manager.registry_syncer.validate_process_config_write"):
        await guarded.factory.update_process_config(name="clone", enabled=True, updated_by="alice")
    with (
        patch(
            "snapper.application.process_manager.strategy_guard.Control",
            side_effect=RuntimeError("audit failed"),
        ),
        pytest.raises(RuntimeError, match="audit failed"),
    ):
        await guarded.factory.update_process_config(
            name="clone", enabled=False, updated_by="alice", override_live_guard=True
        )
    assert (await guarded.factory.get_process_configs())[0].enabled


@pytest.mark.asyncio
async def test_override_does_not_hide_previous_wallet(guarded: GuardCase) -> None:
    """Retain visibility after the operator retargets the config.

    Given: The old wallet still owns the lot.
    When: A fresh sidecar sees only the override history for that wallet.
    Then: The old lot pages and a later sale clears the alert condition.
    """
    await guarded.factory.update_process_config_parameters(
        name="clone",
        parameters={**guarded.params, "wallet_public_id": str(uuid7())},
        updated_by="alice",
        override_live_guard=True,
    )
    watch = StrategyGuardWatch()
    now = datetime.now(UTC)
    with patch.object(
        guarded.repo, "list_users_with_permission", AsyncMock(return_value=[str(uuid7())])
    ):
        assert await watch.scan(guarded.repo, now) == []
        watch.observe(
            "strategy", "btc", now + timedelta(minutes=4), {"exit_guard": "different-wallet"}
        )
        (row,) = await watch.scan(guarded.repo, now + timedelta(minutes=5))
        assert "BTC-EUR" in row["body"]
        await guarded.ledger.fill(await guarded.ledger.instrument("BTC-USD"), "sell")
        assert await watch.scan(guarded.repo, now + timedelta(minutes=6)) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("unreadable", "seconds"), [(False, 900), (True, 600)])
async def test_guard_reminders_survive_restart(
    guarded: GuardCase, monkeypatch: pytest.MonkeyPatch, unreadable: bool, seconds: int
) -> None:
    """Deduplicate persisted reminders independently for each recipient.

    Given: A missing guard with a held lot or an unreadable balance.
    When: The notifier restarts and a second recipient joins mid-interval.
    Then: Each receives a reminder only when their own interval expires.
    """
    monkeypatch.delenv("EXIT_UNSETTLED_REMINDER_SECONDS", raising=False)
    if unreadable:
        monkeypatch.setenv("EXIT_UNSETTLED_REMINDER_SECONDS", str(seconds))
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_guard.load_open_owned_quantity",
            AsyncMock(side_effect=TimeoutError),
        )
    first, second = str(uuid7()), str(uuid7())
    recipients = [first]
    published = AsyncMock()

    def notifier() -> NotifySidecar:
        """Start a new listener over the same alert history."""
        sidecar = NotifySidecar(MagicMock(), guarded.repo, None, "", SequenceTracker(), MagicMock())
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", published)
        return sidecar

    monkeypatch.setattr(
        guarded.repo, "list_users_with_permission", AsyncMock(return_value=recipients)
    )
    now = datetime.now(UTC)
    scan = notifier()._portfolio_drift_recovery_scanner.run_once
    await scan(now)
    fired = now + timedelta(minutes=5)
    await scan(fired)
    published.assert_awaited_once()
    assert published.await_args is not None
    assert ("unavailable" in published.await_args.args[0]["body"]) is unreadable
    scan = notifier()._portfolio_drift_recovery_scanner.run_once
    await scan(fired)
    recipients.append(second)
    await scan(fired + timedelta(minutes=5))
    due = fired + timedelta(seconds=seconds)
    await scan(due - timedelta(microseconds=1))
    assert published.await_count == 2
    await scan(due)
    await scan(due)
    assert published.await_count == 3
    await scan(due + timedelta(minutes=5))
    assert [call.args[0]["user_public_id"] for call in published.await_args_list] == [
        first,
        second,
        first,
        second,
    ]


@pytest.mark.asyncio
async def test_manual_sale_ends_guard_pages_and_allows_disable(guarded: GuardCase) -> None:
    """Verify a manual sale against the same wallet and instrument.

    Given: A disabled strategy's recorded lot has triggered a page.
    When: A live sell is booked without a strategy command or review.
    Then: Ownership is zero, reminders stop and disable needs no override.
    """
    watch = StrategyGuardWatch()
    now = datetime.now(UTC)
    with patch.object(
        guarded.repo, "list_users_with_permission", AsyncMock(return_value=[str(uuid7())])
    ):
        await watch.scan(guarded.repo, now)
        assert len(await watch.scan(guarded.repo, now + timedelta(minutes=5))) == 1
        async with guarded.repo.session() as session:
            instrument = (await session.scalars(select(Instrument.public_id))).one()
        await guarded.ledger.fill(instrument, "sell")
        assert await guarded.ledger.owned() == 0
        assert not await watch.scan(guarded.repo, now + timedelta(days=1))
    response = await guarded.client.patch(
        "/processes/clone/desired-state", json=_body("desired_state", {"action": "disable"})
    )
    assert response.status_code == 200
    assert not await guarded.audit()
