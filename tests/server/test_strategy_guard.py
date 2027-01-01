"""Tests for the guard that keeps an exposed live strategy running."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from httpx import Response
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.process_manager import strategy_guard
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.data.models import Control
from snapper.data.models import Position
from snapper.data.models import ProcessRun
from snapper.data.models import Setting
from snapper.data.models import Signal
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server import process_routes
from tests.data.test_strategy_inventory import _Ledger
from tests.server.test_process_routes import _operator_principal


@dataclass
class GuardCase:
    """One stored live strategy behind the real process routes."""

    repo: SQLAlchemyRepository
    ledger: _Ledger
    client: AsyncClient

    async def store(
        self, *, enabled: bool = True, name: str = "btc", process: str = "", **changes: object
    ) -> None:
        """Store the strategy, with changed parameters if given.

        The process has the name of the strategy unless another one is given.
        """
        parameters: JsonObject = {
            "name": name,
            "exchange": "kraken",
            "inputs": [],
            "outputs": ["BTC-EUR"],
            "wallet_public_id": self.ledger.scope.wallet_public_id,
            "operator_public_id": str(uuid7()),
            "order_base_qty": 0.0004,
            "max_order_base_qty": 0.0004,
            "params": {"ai_review_strategy_public_id": self.ledger.scope.strategy_public_id},
        }
        parameters.update(json.loads(json.dumps(changes)))
        await self.store_process(
            process or name, enabled=enabled, role="strategy", parameters=parameters
        )

    async def store_process(
        self, name: str, *, role: str, parameters: JsonObject, enabled: bool = True
    ) -> None:
        """Store a process of any role."""
        config = {
            "enabled": enabled,
            "class": "a.B",
            "method": "start",
            "role": role,
            "parameters": parameters,
        }
        async with self.repo.session() as session:
            session.add(
                Setting(
                    key=f"process_{name}",
                    value=json.dumps(config),
                    category="process",
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=datetime.now(UTC),
                )
            )
            await session.commit()

    async def launch(self, status: str = "running", **changes: object) -> None:
        """Record a launch with the stored parameters, changed if given."""
        configs = await strategy_guard.read_current_process_configs(self.repo)
        stored = configs["btc"]["parameters"]
        assert isinstance(stored, dict)
        parameters = {**stored, **json.loads(json.dumps(changes))}
        await self.launch_record({"mode": "process", "parameters": parameters}, status)

    async def launch_record(
        self,
        parameters: JsonObject | None,
        status: str = "running",
        name: str = "btc",
        role: str = "strategy",
    ) -> None:
        """Record a launch with exactly these run parameters."""
        async with self.repo.session() as session:
            session.add(
                ProcessRun(
                    public_id=str(uuid7()),
                    process_name=name,
                    role=role,
                    lifecycle="long_running",
                    status=status,
                    parameters=parameters,
                    started_at=datetime.now(UTC),
                    **self.ledger.stamp(),
                )
            )
            await session.commit()

    async def enabled(self) -> bool:
        """Read the stored enabled flag."""
        configs = await strategy_guard.read_current_process_configs(self.repo)
        return bool(configs["btc"]["enabled"])

    async def request(self, action: str, *, override: bool = False) -> Response:
        """Send one operator request."""
        params = {"override_live_guard": "true"} if override else {}
        if action == "stop":
            return await self.client.post("/processes/btc/stop", params=params)
        body = {
            "type": "process_desired_state_request",
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "public_id": str(uuid7()),
            "timestamp": datetime.now(UTC).isoformat(),
            "payload": {"action": action, "restart_nonce": "nonce-0001"},
        }
        return await self.client.patch("/processes/btc/desired-state", json=body, params=params)

    async def records(self) -> list[Control]:
        """Read the stored overrides."""
        async with self.repo.session() as session:
            return list(
                await session.scalars(
                    select(Control).where(
                        Control.message_type == strategy_guard.OVERRIDE_MESSAGE_TYPE
                    )
                )
            )

    async def signal(self, strategy: str) -> str:
        """Store a signal of the named strategy and return its ID."""
        public_id = str(uuid7())
        async with self.repo.session() as session:
            session.add(
                Signal(
                    public_id=public_id,
                    instrument_public_id=str(uuid7()),
                    wallet_public_id=self.ledger.scope.wallet_public_id,
                    fired_at=datetime.now(UTC),
                    side="buy",
                    strength=1.0,
                    reason="test",
                    strategy_name=strategy,
                    **self.ledger.stamp(),
                )
            )
            await session.commit()
        return public_id

    async def review(self, strategy_public_id: str) -> str:
        """Store an approved AI review of a strategy and return its ID."""
        review = self.ledger.review(strategy_public_id, str(uuid7()))
        async with self.repo.session() as session:
            session.add(review)
            await session.commit()
            return review.public_id

    async def command(self, status: str, surface: str = "strategy", **links: str) -> None:
        """Store one order command on the strategy's market, linked to its origin if given."""
        wallet = links.pop("wallet_public_id", self.ledger.scope.wallet_public_id)
        client_order_id = f"cid-{status}-{surface}"
        async with self.repo.session() as session:
            session.add(
                TradeCommand(
                    public_id=str(uuid7()),
                    command_type="create",
                    shard_key=f"kraken.BTC-EUR.live.{wallet[-12:]}",
                    wallet_public_id=wallet,
                    exchange="kraken",
                    instrument="BTC-EUR",
                    mode="live",
                    strategy_id="signal",
                    client_order_id=client_order_id,
                    venue_client_id=client_order_id,
                    side="buy",
                    order_type="limit",
                    quantity=0.0004,
                    price=1.0,
                    status=status,
                    source_surface=surface,
                    created_at=datetime.now(UTC),
                    **links,
                    **self.ledger.stamp(),
                )
            )
            await session.commit()


@pytest.fixture
async def case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[GuardCase]:
    """Mount the process routes over an empty ledger.

    The read limit of the guard is far away, because these tests are about what the
    guard decides and a busy computer can need longer than the limit of production.
    """
    monkeypatch.setattr(strategy_guard, "READ_TIMEOUT_SECONDS", 600.0)
    url = f"sqlite+aiosqlite:///{tmp_path / 'guard.db'}"
    repo = get_repository(url)
    assert isinstance(repo, SQLAlchemyRepository)
    await repo.create_all()
    factory = ProcessLauncherService(MagicMock(spec=AppSettings, db_url=url))
    app = FastAPI()
    app.include_router(process_routes.router)
    app.state.rest_tracker = SequenceTracker()
    app.dependency_overrides[require_authentication] = lambda: _operator_principal()
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[process_routes.get_process_factory] = lambda: factory
    app.dependency_overrides[process_routes.get_repository_for_processes] = lambda: repo
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            yield GuardCase(repo, _Ledger(repo), client)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["disable", "stop"])
async def test_held_lot_needs_a_recorded_override(case: GuardCase, action: str) -> None:
    """A position keeps its strategy running until the operator insists.

    Given: A live strategy that still holds what it bought.
    When: An operator switches it off, first plainly and then with the override.
    Then: The first request changes nothing, the second works and records who
        gave up which position.
    """
    await case.store()
    instrument = await case.ledger.instrument("BTC-EUR")
    await case.ledger.fill(instrument, strategy=case.ledger.scope.strategy_public_id)
    refused = await case.request(action)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["error_code"] == "live_strategy_exposed"
    assert "holds 0.0004 BTC-EUR" in refused.json()["detail"]["reason"]
    assert await case.enabled()
    assert await case.records() == []
    allowed = await case.request(action, override=True)
    assert allowed.status_code == 200, allowed.text
    assert await case.enabled() is (action == "stop")
    (record,) = await case.records()
    assert record.detail == action
    assert json.loads(record.payload or "") == {
        "process": "btc",
        "operator": _operator_principal().username,
        "code": "live_strategy_exposed",
        "holdings": {"BTC-EUR": "0.0004"},
        "working_orders": [],
    }


@pytest.mark.asyncio
async def test_only_open_strategy_orders_count(case: GuardCase) -> None:
    """A working entry order counts, ended and manual orders don't.

    Given: An ended strategy order and a working manual order on the market.
    When: The strategy is disabled, then again after it has a working order.
    Then: The first request passes and the second is refused.
    """
    await case.store()
    await case.ledger.instrument("BTC-EUR")
    await case.command("filled")
    await case.command("accepted", surface="rest")
    assert (await case.request("disable")).status_code == 200
    await case.command("accepted")
    refused = await case.request("disable")
    assert refused.status_code == 409
    assert "has 1 working order(s)" in refused.json()["detail"]["reason"]


@pytest.mark.asyncio
async def test_an_order_of_another_strategy_still_blocks(case: GuardCase) -> None:
    """The guard doesn't rely on what an order says about its sender.

    Given: Two live strategies on one market, and an order that one of them sent.
    When: An operator disables the other one.
    Then: The request is refused.
    """
    await case.store()
    await case.store(name="fresh", params={})
    await case.ledger.instrument("BTC-EUR")
    await case.command("accepted", signal_public_id=await case.signal("fresh"))
    refused = await case.request("disable")
    assert refused.status_code == 409
    assert "has 1 working order(s)" in refused.json()["detail"]["reason"]


@pytest.mark.asyncio
async def test_short_position_counts(case: GuardCase) -> None:
    """A short position is found although owned buys show nothing.

    Given: A live short position on the strategy's market.
    When: The strategy is disabled.
    Then: The request is refused.
    """
    await case.store()
    instrument = await case.ledger.instrument("BTC-EUR")
    async with case.repo.session() as session:
        session.add(
            Position(
                public_id=str(uuid7()),
                instrument_public_id=instrument,
                wallet_public_id=case.ledger.scope.wallet_public_id,
                mode="live",
                quantity=-0.5,
                realized_pnl=0.0,
                **case.ledger.stamp(),
            )
        )
        await session.commit()
    refused = await case.request("disable")
    assert refused.status_code == 409
    assert "holds -0.5 BTC-EUR" in refused.json()["detail"]["reason"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes",
    [{"exchange": "paper"}, {"wallet_public_id": ""}, {}],
    ids=["paper", "without-wallet", "unknown-instrument"],
)
async def test_nothing_to_protect(case: GuardCase, changes: dict[str, str]) -> None:
    """A strategy that can't hold anything is switched off as before.

    Given: A paper strategy, one without a wallet, or one whose market has no
        instrument and therefore no fills.
    When: An operator disables it.
    Then: The request passes and leaves no override record.
    """
    await case.store(**changes)
    assert (await case.request("disable")).status_code == 200
    assert not await case.enabled()
    assert await case.records() == []


@pytest.mark.asyncio
async def test_unknown_exposure_is_refused(case: GuardCase) -> None:
    """An unreadable exposure isn't treated as none, and never blocks for good.

    Given: A live strategy whose wallet label doesn't resolve.
    When: An operator disables it without and with the override.
    Then: The first request is refused as unknown, the second passes and the
        record says that the exposure was unknown.
    """
    await case.store(wallet_public_id="label:missing")
    refused = await case.request("disable")
    assert refused.status_code == 409
    assert refused.json()["detail"]["error_code"] == "live_strategy_exposure_unavailable"
    assert (await case.request("disable", override=True)).status_code == 200
    (record,) = await case.records()
    evidence = json.loads(record.payload or "")
    assert evidence["holdings"] is None
    assert evidence["working_orders"] is None


@pytest.mark.asyncio
async def test_restart_is_not_guarded(case: GuardCase) -> None:
    """A restart keeps the watch and needs no check.

    Given: An enabled live strategy.
    When: An operator restarts it.
    Then: The guard isn't asked.
    """
    await case.store()
    with (
        patch.object(process_routes, "guard_live_strategy", AsyncMock()) as guard,
        patch(
            "snapper.application.process_manager.registry_syncer.validate_process_config_write",
            AsyncMock(),
        ),
    ):
        assert (await case.request("restart")).status_code == 200
    guard.assert_not_awaited()


@pytest.mark.asyncio
async def test_unconfigured_strategy_has_no_exposure(case: GuardCase) -> None:
    """A name without a stored config is left to the caller's own answer.

    Given: No stored process of that name.
    When: The guard is asked.
    Then: It doesn't refuse.
    """
    action = strategy_guard.OperatorAction("gone", "stop", "alice", False)
    await strategy_guard.guard_live_strategy(case.repo, action)
    assert await case.records() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["disable", "stop"])
@pytest.mark.parametrize("stored", ["wallet", "paper"])
async def test_the_running_launch_counts_until_it_ends(
    case: GuardCase, action: str, stored: str
) -> None:
    """A pending config edit doesn't hide what the running process looks after.

    Given: A strategy with a working order, started on one wallet, whose stored
        config already names another wallet or paper trading.
    When: An operator switches it off, then again after that launch has ended.
    Then: The first request is refused for the order and the second passes.
    """
    changes = {"wallet_public_id": str(uuid7())} if stored == "wallet" else {"exchange": "paper"}
    await case.store(**changes)
    await case.ledger.instrument("BTC-EUR")
    await case.command("accepted")
    await case.launch(
        status="completed", exchange="kraken", wallet_public_id=case.ledger.scope.wallet_public_id
    )
    assert (await case.request(action)).status_code == 200
    await case.launch(exchange="kraken", wallet_public_id=case.ledger.scope.wallet_public_id)
    refused = await case.request(action)
    assert refused.status_code == 409, refused.text
    assert "has 1 working order(s)" in refused.json()["detail"]["reason"]


@pytest.mark.asyncio
async def test_holdings_name_the_wallet_when_two_are_involved(case: GuardCase) -> None:
    """Two wallets with the same market stay apart in the answer.

    Given: A lot on the wallet of the running launch, and a stored config with
        another wallet.
    When: An operator disables the strategy.
    Then: The refusal says which wallet holds the lot.
    """
    await case.store(wallet_public_id=str(uuid7()))
    instrument = await case.ledger.instrument("BTC-EUR")
    await case.ledger.fill(instrument, strategy=case.ledger.scope.strategy_public_id)
    wallet = case.ledger.scope.wallet_public_id
    await case.launch(wallet_public_id=wallet)
    refused = await case.request("disable")
    assert refused.status_code == 409
    assert f"holds 0.0004 BTC-EUR (wallet {wallet})" in refused.json()["detail"]["reason"]


@pytest.mark.asyncio
async def test_a_fill_during_the_check_is_not_missed(
    case: GuardCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An order that fills while the guard reads is seen in one place or the other.

    Given: A live strategy with a working order.
    When: The order fills between the reads of owned lots and working orders.
    Then: Disabling the strategy is refused.
    """
    await case.store()
    instrument = await case.ledger.instrument("BTC-EUR")
    await case.command("accepted")
    has_filled = False

    def fill_after(name: str) -> None:
        """Let the order fill once the first of the two reads is done."""
        read = getattr(strategy_guard, name)

        async def reading(*args: object) -> object:
            """Read, then fill the order unless that already happened."""
            nonlocal has_filled
            result = await read(*args)
            if not has_filled:
                has_filled = True
                async with case.repo.session() as session:
                    await session.execute(update(TradeCommand).values(status="filled"))
                    await session.commit()
                await case.ledger.fill(instrument, strategy=case.ledger.scope.strategy_public_id)
            return result

        monkeypatch.setattr(strategy_guard, name, reading)

    for name in ("_owned_quantity", "_working_orders"):
        fill_after(name)
    refused = await case.request("disable")
    assert has_filled
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["error_code"] == "live_strategy_exposed"


@pytest.mark.asyncio
@pytest.mark.parametrize("wallet", ["", None])
async def test_a_live_launch_without_a_wallet_is_unknown(
    case: GuardCase, wallet: str | None
) -> None:
    """A stored paper config doesn't excuse a live launch that names no wallet.

    Given: A paper config, and a running launch on Kraken without a wallet.
    When: An operator disables the strategy.
    Then: The request is refused as unknown.
    """
    await case.store(exchange="paper")
    await case.launch(exchange="kraken", wallet_public_id=wallet)
    refused = await case.request("disable")
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["error_code"] == "live_strategy_exposure_unavailable"


@pytest.mark.asyncio
@pytest.mark.parametrize("recorded", [None, {"mode": "process"}])
async def test_a_launch_without_parameters_is_unknown(
    case: GuardCase, recorded: JsonObject | None
) -> None:
    """A running launch that can't say what it trades counts as unknown.

    Given: A running launch without recorded parameters.
    When: An operator disables the strategy.
    Then: The request is refused as unknown.
    """
    await case.store()
    await case.launch_record(recorded)
    refused = await case.request("disable")
    assert refused.status_code == 409
    assert refused.json()["detail"]["error_code"] == "live_strategy_exposure_unavailable"


@pytest.mark.asyncio
async def test_a_read_over_the_limit_counts_as_unknown(
    case: GuardCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A guard that can't read in time refuses instead of guessing.

    Given: A live strategy without a position, and a read limit that is already over.
    When: An operator disables the strategy.
    Then: The request is refused as unknown and the strategy stays enabled.
    """
    await case.store()
    await case.ledger.instrument("BTC-EUR")
    monkeypatch.setattr(strategy_guard, "READ_TIMEOUT_SECONDS", 0.0)
    refused = await case.request("disable")
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["error_code"] == "live_strategy_exposure_unavailable"
    assert await case.enabled()
