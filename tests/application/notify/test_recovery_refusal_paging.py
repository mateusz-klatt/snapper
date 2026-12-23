"""Page the owners when the trader refuses orders until a restart."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import Literal
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import zmq
from sqlalchemy import select

import snapper.application.engine.trader as trader_module
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.notify.recovery_refusal_paging import RECOVERY_REFUSAL_TOPIC
from snapper.application.notify.recovery_refusal_paging import RecoveryRefusal
from snapper.application.notify.recovery_refusal_paging import RecoveryRefusalPage
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertEvent
from snapper.data.models import Operator
from snapper.data.models import User
from snapper.data.models import UserOperatorMembership
from snapper.data.models import WalletCredential
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertDeliveryInsertRow
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import TradeProjectionCheckpointRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import ExecutionData
from tests.application.engine.test_checkpoint_recovery import _make_checkpoint
from tests.application.engine.test_checkpoint_recovery import _make_coord
from tests.application.engine.test_checkpoint_recovery import _make_venue_event
from tests.application.engine.test_checkpoint_recovery import _set_sqlalchemy_repo
from tests.application.notify.test_sidecar import _FakeMessagePublisher
from tests.application.notify.test_sidecar import _make_sidecar
from tests.application.notify.test_sidecar import _seed_device
from tests.application.notify.test_sidecar import _ts

WALLET = "00000000-0000-7000-8000-aabbccddeeff"
OTHER_WALLET = "00000000-0000-7000-8000-112233445566"
ADMIN = "00000000-0000-7000-8000-000000000001"
OWNER = "00000000-0000-7000-8000-000000000002"
OTHER_OWNER = "00000000-0000-7000-8000-000000000003"
_LIVE_SHARD = "kraken.BTC-USD.live.waabbccddeeff"
_PAPER_SHARD = "paper.BTC-USD.paper.waabbccddeeff.heartbeat"


class _Desk:
    """A notifier on a real database, reached only by the trader's notices."""

    def __init__(self, repo: SQLAlchemyRepository) -> None:
        self.repo = repo
        self.sidecar, self.apns = _make_sidecar(repo)
        self.web = _FakeMessagePublisher()
        self.sidecar._publisher = cast(MessagePublisher, self.web)

    async def deliver(self, topic: str, page: RecoveryRefusalPage) -> None:
        """Hand one notice to the notifier as the bus would."""
        await self.sidecar._dispatch(topic, page.publish_to(topic), datetime.now(UTC))

    async def alerts(self) -> list[AlertEvent]:
        """Read every stored alert, oldest first."""
        async with self.repo.session() as session:
            return list(await session.scalars(select(AlertEvent).order_by(AlertEvent.id)))


async def _seed_owners(repo: SQLAlchemyRepository) -> None:
    """Store an admin, and two live wallets that belong to a different owner each."""
    stamp = {"session_id": "t", "sequence_id": 1, "timestamp": _ts(), "known_to": KNOWN_TO_MAX}
    async with repo.session() as session:
        for user, role in ((ADMIN, "admin"), (OWNER, "operator"), (OTHER_OWNER, "operator")):
            session.add(
                User(
                    public_id=user,
                    username=user,
                    email=f"{user}@example.test",
                    password_hash="x",
                    role=role,
                    created_at=_ts(),
                    **stamp,
                )
            )
        for wallet, owner in ((WALLET, OWNER), (OTHER_WALLET, OTHER_OWNER)):
            operator = str(uuid7())
            session.add_all(
                [
                    Operator(public_id=operator, label=operator, **stamp),
                    UserOperatorMembership(
                        user_public_id=owner, operator_public_id=operator, **stamp
                    ),
                    WalletCredential(
                        wallet_public_id=wallet,
                        exchange="kraken",
                        credential_type="api_key_secret",
                        encrypted_payload="{}",
                        **stamp,
                    ),
                    WalletOperatorScopeGrant(
                        operator_public_id=operator,
                        wallet_public_id=wallet,
                        granted_by_user_public_id=ADMIN,
                        scope_kind="underlying",
                        underlying_public_id=str(uuid7()),
                        **stamp,
                    ),
                ]
            )
        await session.commit()


@pytest.fixture
async def desk(tmp_path: Path) -> AsyncIterator[_Desk]:
    """Provide the notifier on an isolated schema with real users, desks and grants."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'alerts.db'}")
    await repo.create_all()
    await _seed_owners(repo)
    try:
        yield _Desk(repo)
    finally:
        await repo.engine.dispose()


def _checkpoint(shard: str, *, extra_cash: float = 0.0) -> TradeProjectionCheckpointRow:
    """Store the result of one buy of 0.5 at 50000, optionally with cash that no fill explains."""
    checkpoint = _make_checkpoint(
        shard_key=shard,
        position_opened_at=datetime(2024, 6, 1, 1, tzinfo=UTC),
        cash=10000.0 - (0.5 * 50000.0 + 0.01) + extra_cash,
        realized_pnl=-0.01,
        last_venue_event_id=1,
        seen_exec_ids='["E-1"]',
    )
    checkpoint["wallet_public_id"] = WALLET
    return checkpoint


async def _start(
    monkeypatch: pytest.MonkeyPatch, checkpoint: TradeProjectionCheckpointRow
) -> TraderCoordinator:
    """Run the recovery of a fresh trader on one checkpoint and the fill behind it."""
    shard = checkpoint["shard_key"]
    exchange, _instrument, mode = shard.split(".")[:3]
    event = _make_venue_event(1, shard, fill_price=50000.0, fill_size=0.5, exec_id="E-1")
    event.update({"exchange": exchange, "mode": mode, "wallet_public_id": WALLET})
    event["trade_id"] = "E-1"
    coord = _make_coord(monkeypatch)
    repo = AsyncMock(
        spec=SQLAlchemyRepository,
        get_all_checkpoints=AsyncMock(return_value=[checkpoint]),
        get_venue_events_after=AsyncMock(return_value=[event]),
        get_executions_for_recovery=AsyncMock(return_value=[]),
        get_active_orders_for_recovery=AsyncMock(return_value=[]),
        get_instrument_public_id_by_symbol=AsyncMock(return_value="inst-pid"),
        get_recovery_symbol_owners=AsyncMock(return_value={"inst-pid"}),
        shard_has_any_accruals=AsyncMock(return_value=False),
    )
    _set_sqlalchemy_repo(coord, repo)
    coord._wallet_short_to_id = {"aabbccddeeff": WALLET}
    await coord._recover_engine_state()
    return coord


async def _trade(
    coord: TraderCoordinator, monkeypatch: pytest.MonkeyPatch, send: AsyncMock, notices: int
) -> None:
    """Run the trading loop until the trader has sent this many notices, then stop it."""
    enough = asyncio.Event()

    async def carry(topic: str, page: RecoveryRefusalPage, *, flags: int) -> None:
        """Pass a notice on, and hold the trader once there were enough."""
        if enough.is_set():
            await asyncio.Event().wait()
        assert (topic, flags) == (RECOVERY_REFUSAL_TOPIC, zmq.NOBLOCK)
        try:
            await send(topic, page)
        finally:
            if send.await_count >= notices:
                enough.set()

    async def listen() -> None:
        """Stand in for the required worker and end the loop."""
        await enough.wait()

    async def idle() -> None:
        """Do nothing."""

    coord.msg_publisher = MagicMock(send=carry)
    coord.outbox = None
    monkeypatch.setattr(trader_module, "_RECOVERY_REFUSAL_REPEAT_SECONDS", 0.0)
    monkeypatch.setattr(coord, "_listen_signals", listen)
    monkeypatch.setattr(coord, "_signal_health_monitor", idle)
    monkeypatch.setattr(coord, "_funding_accrual_loop", idle)
    monkeypatch.setattr(coord, "_create_reconciliation_tasks", lambda: [])
    for scanner in ("guard_scanner", "order_resolution", "live_halt_sweeper"):
        monkeypatch.setattr(coord, f"_create_{scanner}_task", lambda: None)
    async with asyncio.timeout(20):
        with pytest.raises(RuntimeError, match="listener exited before stop"):
            await coord._run_trading_loop()


async def test_contradicting_checkpoint_alerts_once_per_start(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send one stored, delivered alert per user although the notice repeats.

    Given: A checkpoint whose cash differs from the replay of its fills.
    When: The trader recovers and repeats its notice, and the same happens after a restart.
    Then: Per start, each owner and admin gets one alert on the web, and a phone one push.
    """
    await _seed_device(desk.repo, OWNER)
    for start in (1, 2):
        coord = await _start(monkeypatch, _checkpoint(_PAPER_SHARD, extra_cash=0.01))
        assert coord._recovery_certification_failed is True
        await _trade(coord, monkeypatch, AsyncMock(side_effect=desk.deliver), notices=3)
        alerts = await desk.alerts()
        users = [alert.user_public_id for alert in alerts[-3:]]
        assert (len(alerts), users) == (3 * start, [ADMIN, OWNER, OTHER_OWNER])
        assert (len(desk.web.sends), desk.apns.send.await_count) == (3 * start, start)
    alert = alerts[-1]
    assert (alert.alert_type, alert.priority) == ("critical_system_error", "high")
    assert alert.is_safety_critical is True
    assert alert.title == "Trader refuses all orders"
    assert alert.body == (
        "The trader could not verify its recorded positions. It refuses new orders, closes and"
        " fired stops in all wallets until a restart can verify them. Cancels still work."
        " The trader log names the cause."
    )
    assert alerts[0].thread_key != alert.thread_key


@pytest.mark.parametrize(("fault", "first"), [("lost", 0), ("unsent", 0), ("unstored", 2)])
async def test_next_notice_repairs_a_failure(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, fault: str, first: int
) -> None:
    """Page everybody once even if the first notice fails on its way.

    Given: A refusing trader whose first notice is lost, cannot be sent, or cannot be stored
        for one of the three users.
    When: The trader goes on trading and repeats the notice.
    Then: The first notice reaches only the users without a fault, and the second one the rest.
    """
    insert = desk.repo.insert_alert_event_if_dedup_absent
    stored: list[int] = []

    async def store(row: AlertEventInsertRow, pushes: list[AlertDeliveryInsertRow]) -> str | None:
        """Fail the first write when the database is the broken part."""
        if fault == "unstored" and write.await_count == 1:
            raise RuntimeError("alert database unavailable")
        return await insert(row, pushes)

    async def send(topic: str, page: RecoveryRefusalPage) -> None:
        """Lose or refuse the first notice when the bus is the broken part."""
        try:
            if bus.await_count == 1 and fault == "unsent":
                raise zmq.ZMQError(zmq.EAGAIN)
            if bus.await_count > 1 or fault != "lost":
                await desk.deliver(topic, page)
        finally:
            stored.append(len(await desk.alerts()))

    write = AsyncMock(side_effect=store)
    bus = AsyncMock(side_effect=send)
    monkeypatch.setattr(desk.repo, "insert_alert_event_if_dedup_absent", write)
    coord = await _start(monkeypatch, _checkpoint(_PAPER_SHARD, extra_cash=0.01))
    await _trade(coord, monkeypatch, bus, notices=3)
    assert stored == [first, 3, 3]
    assert {alert.user_public_id for alert in await desk.alerts()} == {ADMIN, OWNER, OTHER_OWNER}


@pytest.mark.parametrize(
    ("wallets", "users"),
    [({"aabbccddeeff": WALLET}, [ADMIN, OWNER]), ({}, [ADMIN])],
    ids=["known-wallet", "unknown-wallet"],
)
async def test_failed_market_pages_only_its_owner(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, wallets: dict[str, str], users: list[str]
) -> None:
    """Keep one wallet's market from the owners of other wallets.

    Given: A live market whose checkpoint comes from a newer calculation, so it alone is refused.
    When: The trader reports it.
    Then: The wallet's owner and the admin learn which market it is, and nobody else.
    """
    checkpoint = _checkpoint(_LIVE_SHARD)
    checkpoint["projection_calc_version"] = PROJECTION_CALC_VERSION + 1
    coord = await _start(monkeypatch, checkpoint)
    assert coord._recovery_certification_failed is False
    coord._wallet_short_to_id = wallets
    await _trade(coord, monkeypatch, AsyncMock(side_effect=desk.deliver), notices=2)
    alerts = await desk.alerts()
    assert [alert.user_public_id for alert in alerts] == users
    assert alerts[0].wallet_public_id == wallets.get("aabbccddeeff")
    assert alerts[0].title == "Trader refuses orders for one market"
    assert alerts[0].body == (
        "The trader could not verify its recorded positions. It refuses new orders, closes and"
        " fired stops for BTC-USD on kraken (wallet aabbccddeeff) until a restart can verify them."
        " Cancels still work. The trader log names the cause."
    )


def _fill(exchange: Literal["kraken", "paper"], market: str) -> ExecutionData:
    """Report a completed buy that no engine of the trader knows."""
    now = datetime.now(UTC)
    return ExecutionData(
        public_id=str(uuid7()),
        timestamp=now,
        session_id="executor",
        sequence_id=1,
        trade_id="T-1",
        exchange_order_id="O-1",
        client_order_id="unknown-order",
        exchange=exchange,
        instrument=market,
        side="buy",
        size=4.0,
        price=2.0,
        last_size=4.0,
        last_price=2.0,
        fee=0.01,
        fee_asset="EUR",
        status="filled",
        executed_at=now,
    )


async def test_unowned_fill_pages_every_live_owner(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tell every owner about each market that is closed for all wallets.

    Given: A certified trader.
    When: Live fills arrive in two markets that belong to none of its engines.
    Then: Both owners and the admin get one alert per market, and neither replaces the other.
    """
    coord = await _start(monkeypatch, _checkpoint(_PAPER_SHARD))
    for market in ("ADA-EUR", "XRP-EUR"):
        topic = f"orders.events.kraken.{market}.executed"
        await coord._handle_execution_fill(topic, _fill("kraken", market))
    await _trade(coord, monkeypatch, AsyncMock(side_effect=desk.deliver), notices=4)
    alerts = await desk.alerts()
    assert [alert.user_public_id for alert in alerts] == 2 * [ADMIN, OWNER, OTHER_OWNER]
    assert len({alert.thread_key for alert in alerts}) == 2
    assert alerts[-1].title == "Trader refuses orders for one market"
    assert alerts[-1].body == (
        "The trader could not assign a fill to a position. It refuses new orders, closes and"
        " fired stops for XRP-EUR on kraken (all wallets) until a restart can assign it."
        " Cancels still work. The trader log names the cause."
    )


async def test_paper_market_and_certified_trader_stay_silent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Page a single market only when real money is involved.

    Given: A certified trader, and one that refuses single paper markets for both reasons.
    When: Each looks for something to report.
    Then: Neither has a notice to send, and a trader without a publisher ends the report.
    """
    certified = await _start(monkeypatch, _checkpoint(_PAPER_SHARD))
    assert certified._recovery_refusals() == []
    checkpoint = _checkpoint(_PAPER_SHARD)
    checkpoint["projection_calc_version"] = PROJECTION_CALC_VERSION + 1
    paper = await _start(monkeypatch, checkpoint)
    await paper._handle_execution_fill(
        "orders.events.paper.XRP-EUR.executed", _fill("paper", "XRP-EUR")
    )
    assert paper._recovery_certification_failed is False
    assert len(paper._failed_recovery_shard_prefixes) == len(paper._unowned_fill_scopes) == 1
    assert paper._recovery_refusals() == []
    paper.msg_publisher = None
    async with asyncio.timeout(5):
        await paper._report_recovery_refusals()


async def test_notifier_survives_an_unusable_notice(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the notifier running when it cannot read a notice or its recipients.

    Given: A malformed notice, and a database that cannot name the recipients.
    When: Both arrive before the trader repeats a good notice.
    Then: Nothing is raised, and only the good notice is stored.
    """
    page = RecoveryRefusalPage(
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        session_id=str(uuid7()),
        refusal=RecoveryRefusal(),
    )
    await desk.sidecar._dispatch(RECOVERY_REFUSAL_TOPIC, b"{}", datetime.now(UTC))
    with monkeypatch.context() as patch:
        patch.setattr(
            desk.repo, "list_users_with_permission", AsyncMock(side_effect=RuntimeError("down"))
        )
        await desk.deliver(RECOVERY_REFUSAL_TOPIC, page)
    assert await desk.alerts() == []
    await desk.deliver(RECOVERY_REFUSAL_TOPIC, page)
    assert len(await desk.alerts()) == 3
