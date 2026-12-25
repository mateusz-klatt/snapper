"""A live strategy close that the coordinator refuses must reach the wallet's owners."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
import zmq

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.notify.rules.registry_factory import load_default_registry
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.config.app import AppSettings
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSide
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.schemas.data import SignalData
from tests.application.engine.live_strategy_fixtures import stub_live_signal_policy

NOW = datetime(2026, 12, 18, 18, 0, tzinfo=UTC)
WALLET = "01975a8b-3c7d-7000-8000-abcdef123456"


def _signal(
    side: TradeSide = "sell", strength: float = 0.0, exchange: OrderExchange = "kraken"
) -> SignalData:
    """Build a strategy target, by default flat."""
    return SignalData(
        public_id="signal-1",
        timestamp=NOW,
        fired_at=NOW,
        session_id=WALLET,
        sequence_id=1,
        instrument="BTC-USD",
        exchange=exchange,
        side=side,
        strength=strength,
        reason="target",
        price=100.0,
        strategy_name="sma50",
        wallet_public_id=WALLET,
    )


class _Desk:
    """Real coordinator routing with a stubbed engine and a recorded bus."""

    def __init__(self, coordinator: TraderCoordinator, position: float) -> None:
        """Register one engine that holds the position and sends no order."""
        self.coordinator = coordinator
        self.send = AsyncMock()
        coordinator.msg_publisher = MagicMock(send=self.send)
        self.engine = MagicMock(
            spec=TradingEngineService,
            position_qty=position,
            pending_client_order_id=None,
            last_sizing_refusal_reason=None,
            wallet_public_id=WALLET,
        )
        self.engine._shard_key = "kraken.BTC-USD.live"
        self.engine.execute_desired_units = AsyncMock(return_value=None)
        key = coordinator._build_engine_key("BTC-USD", "kraken", "live", WALLET)
        coordinator.engines[key] = self.engine
        coordinator._get_or_create_signal_engine = AsyncMock(return_value=self.engine)

    def reasons(self) -> list[str]:
        """Return the reason of every published notice."""
        pages: list[str] = []
        for call in self.send.await_args_list:
            topic, page = call.args
            assert call.kwargs == {"flags": zmq.NOBLOCK}
            assert topic == STRATEGY_CLOSE_REFUSED_TOPIC
            assert isinstance(page, StrategyCloseRefusedPage)
            pages.append(page.reason)
        return pages


@pytest.fixture
def desk(monkeypatch: pytest.MonkeyPatch) -> _Desk:
    """Build a coordinator whose engine is long 0.5 BTC."""
    settings = MagicMock(spec=AppSettings, db_url="sqlite+aiosqlite:///:memory:")
    repository = MagicMock(spec=SQLAlchemyRepository)
    trader = "snapper.application.engine.trader"
    monkeypatch.setattr(f"{trader}.get_settings", lambda: settings)
    monkeypatch.setattr(f"{trader}.get_repository", lambda _url: repository)
    monkeypatch.setattr(f"{trader}.is_tradeable", lambda _symbol, _venue: True)
    monkeypatch.setattr(f"{trader}.refuse_oneshot_signal", AsyncMock(return_value=False))
    stub_live_signal_policy(monkeypatch)
    coordinator = TraderCoordinator()
    coordinator._current_topic = "signals.kraken.BTC-USD.live"
    coordinator.execution_publisher = MagicMock()
    return _Desk(coordinator, 0.5)


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (CapsViolationError(LIVE_HALT_LATCHED), LIVE_HALT_LATCHED),
        (RuntimeError("password=hidden"), "RuntimeError"),
    ],
    ids=["cap", "failure"],
)
async def test_refused_admission_notifies_the_owner(
    desk: _Desk, error: Exception, reason: str
) -> None:
    """Carry a refusal without an order from the coordinator to an alert.

    Given: A strategy that wants to close a live long.
    When: The admission raises before the command is stored.
    Then: The default rules alert the owner with a short code and no error text.
    """
    desk.engine.execute_desired_units.side_effect = error
    await desk.coordinator._on_signal(_signal())
    assert desk.reasons() == [reason]
    payload = desk.send.await_args_list[0].args[1].to_json().encode("utf-8")
    repo = MagicMock(
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=["owner-1"]),
        list_alert_events_with_dedup_key=AsyncMock(return_value=[]),
    )
    rules = load_default_registry().get_longest_match(STRATEGY_CLOSE_REFUSED_TOPIC)
    assert len(rules) == 1
    rows = await rules[0].evaluate(STRATEGY_CLOSE_REFUSED_TOPIC, payload, repo, NOW)
    assert [(row["user_public_id"], row["alert_type"]) for row in rows] == [
        ("owner-1", "order_rejected")
    ]
    assert rows[0].get("is_safety_critical") is True
    assert rows[0].get("wallet_public_id") == WALLET
    assert rows[0]["body"] == (
        f"sma50 could not close BTC-USD on kraken: {reason}. The position may still be open."
    )
    assert await rules[0].evaluate(STRATEGY_CLOSE_REFUSED_TOPIC, b"{}", repo, NOW) == []


async def test_temporary_refusal_never_hides_the_final_one(desk: _Desk) -> None:
    """Alert when a close is given up, even right after a retried attempt.

    Given: A close that was refused with a retryable code and caused an alert.
    When: The same refusal repeats and then a final refusal follows within 15 minutes.
    Then: The repeat stays silent and the final refusal alerts again.
    """
    stored: list[str] = []

    async def earlier(
        *, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[dict[str, str]]:
        """Return an alert when this key already fired."""
        assert (user_public_id, since < NOW) == ("owner-1", True)
        return [{"public_id": "earlier"}] if dedup_key in stored else []

    repo = MagicMock(
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=["owner-1"]),
        list_alert_events_with_dedup_key=AsyncMock(side_effect=earlier),
    )
    rule = load_default_registry().get_longest_match(STRATEGY_CLOSE_REFUSED_TOPIC)[0]
    alerts: list[int] = []
    for code in (LIVE_HALT_REDUCTION_UNPROVEN, LIVE_HALT_REDUCTION_UNPROVEN, LIVE_HALT_LATCHED):
        await desk.coordinator._report_refused_close(_signal(), code)
        payload = desk.send.await_args_list[-1].args[1].to_json().encode("utf-8")
        rows = await rule.evaluate(STRATEGY_CLOSE_REFUSED_TOPIC, payload, repo, NOW)
        stored.extend(str(row.get("dedup_key")) for row in rows)
        alerts.append(len(rows))
    assert alerts == [1, 0, 1]


@pytest.mark.parametrize(
    ("sizing", "reasons"),
    [
        (None, ["not-sent"]),
        ("lot-zero", ["lot-zero"]),
        ("target-reached", []),
        ("order-in-flight", []),
    ],
)
async def test_engine_without_an_order_reports_its_reason(
    desk: _Desk, sizing: str | None, reasons: list[str]
) -> None:
    """Report an engine that sent nothing, unless nothing was left to do.

    Given: A close for which the engine returns no command.
    When: The coordinator finishes the signal.
    Then: The sizing reason is reported, except for a reached target or an open order.
    """
    desk.engine.last_sizing_refusal_reason = sizing
    await desk.coordinator._on_signal(_signal())
    assert desk.reasons() == reasons


async def test_routing_and_sizing_refusals_are_reported(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover every refusal between the signal and the engine.

    Given: A close of a live long.
    When: Sizing, a halted shard, the topic or the recovery check refuses it.
    Then: Each refusal is reported with its reason.
    """
    coordinator = desk.coordinator
    with monkeypatch.context() as sizing:
        sizing.setattr(
            "snapper.application.engine.trader.prepare_configured_strategy_order",
            AsyncMock(return_value=None),
        )
        await coordinator._on_signal(_signal())
    with monkeypatch.context() as halted:
        halted.setattr(coordinator.trade_service, "is_halted", lambda _key: True)
        await coordinator._on_signal(_signal())
    coordinator._current_topic = "not-a-signal-topic"
    await coordinator._on_signal(_signal())
    coordinator._recovery_certification_failed = True
    await coordinator._on_signal(_signal())
    assert desk.reasons() == ["sizing", "shard-halted", "routing-invalid", "recovery-uncertified"]


@pytest.mark.parametrize(
    ("position", "signal", "closes"),
    [
        (0.5, _signal("buy", 0.2), True),
        (0.5, _signal("buy", 0.0), True),
        (0.5, _signal("buy", 0.9), False),
        (-0.5, _signal("buy", 0.1), True),
        (-0.5, _signal("sell", 0.9), False),
        (0.0, _signal("sell", 0.0), False),
        (None, _signal("sell", 0.0), True),
        (None, _signal("buy", 0.1), False),
        (0.5, _signal("sell", 0.0, "paper"), False),
        (0.5, _signal().model_copy(update={"wallet_public_id": " "}), False),
    ],
    ids=[
        "smaller long",
        "flat long",
        "larger long",
        "short to long",
        "larger short",
        "already flat",
        "unknown position, flat target",
        "unknown position, entry",
        "paper",
        "no wallet",
    ],
)
async def test_only_a_smaller_live_position_is_reported(
    desk: _Desk, position: float | None, signal: SignalData, closes: bool
) -> None:
    """Stay silent about refused entries, flat books and paper.

    Given: A known or unknown position.
    When: A target is refused.
    Then: It is reported only if it would have reduced a live position.
    """
    if position is None:
        desk.coordinator.engines.clear()
    else:
        desk.engine.position_qty = position
    await desk.coordinator._report_refused_close(signal, "refused")
    assert desk.reasons() == (["refused"] if closes else [])


async def test_failed_report_never_reaches_the_signal_path(desk: _Desk) -> None:
    """Keep signal handling alive when the bus or the publisher is missing.

    Given: A refused close.
    When: The send fails, or no publisher exists yet.
    Then: Nothing is raised.
    """
    desk.send.side_effect = OSError("bus down")
    await desk.coordinator._report_refused_close(_signal(), "refused")
    desk.send.assert_awaited_once()
    desk.coordinator.msg_publisher = None
    await desk.coordinator._report_refused_close(_signal(), "refused")
    desk.send.assert_awaited_once()


async def test_open_paired_leg_alerts_apart_from_rejected_orders(desk: _Desk) -> None:
    """Tell the owners about an open leg although its order was just rejected.

    Given: Final and temporary alerts for the same position within the window.
    When: The notices for a waiting leg and for a leg handed to an operator arrive.
    Then: Each alerts once under its own key and says that the leg is unhedged.
    """
    prefix = "refused_reduction"
    scope = f"{WALLET}.kraken.BTC-USD"
    stored = [f"{prefix}.final.{scope}", f"{prefix}.temporary.{scope}"]
    await desk.coordinator._report_refused_close(_signal(), LIVE_HALT_LATCHED)
    page = desk.send.await_args_list[0].args[1]

    async def earlier(
        *, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[dict[str, str]]:
        """Return an alert when this key already fired."""
        assert (user_public_id, since < NOW) == ("owner-1", True)
        return [{"public_id": "earlier"}] if dedup_key in stored else []

    repo = MagicMock(
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=["owner-1"]),
        list_alert_events_with_dedup_key=AsyncMock(side_effect=earlier),
    )
    rule = load_default_registry().get_longest_match(STRATEGY_CLOSE_REFUSED_TOPIC)[0]
    bodies: list[str] = []
    for state in ("waiting", "waiting", "manual", "manual"):
        payload = page.model_copy(update={"paired_leg": state}).to_json().encode("utf-8")
        rows = await rule.evaluate(STRATEGY_CLOSE_REFUSED_TOPIC, payload, repo, NOW)
        stored.extend(str(row.get("dedup_key")) for row in rows)
        bodies.extend(row["body"] for row in rows)
    place = f"BTC-USD on kraken: {LIVE_HALT_LATCHED}. The leg is open and unhedged."
    assert bodies == [
        f"sma50 cannot close one leg of a broken pair yet, {place} Snapper is still trying.",
        (
            f"sma50 stopped trying to close one leg of a broken pair, {place} "
            "An operator must close it."
        ),
    ]
    assert stored[2:] == [f"{prefix}.paired_temporary.{scope}", f"{prefix}.paired_final.{scope}"]


async def test_refused_stop_alerts_apart_from_a_refused_close(desk: _Desk) -> None:
    """Tell the owners what became of each stop although a close was just refused.

    Given: A final alert for the same position within the window.
    When: Two notices arrive that a bracket waits, two that it ended, and one that a
        trailing stop of the same position ended.
    Then: Each plan alerts once for each state, under its own key, and the text says
        what to do.
    """
    scope = f"{WALLET}.kraken.BTC-USD"
    stored = [f"refused_reduction.final.{scope}"]
    await desk.coordinator._report_refused_close(_signal(), LIVE_HALT_LATCHED)
    page = desk.send.await_args_list[0].args[1]

    async def earlier(
        *, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[dict[str, str]]:
        """Return an alert when this key already fired."""
        assert (user_public_id, since < NOW) == ("owner-1", True)
        return [{"public_id": "earlier"}] if dedup_key in stored else []

    repo = MagicMock(
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=["owner-1"]),
        list_alert_events_with_dedup_key=AsyncMock(side_effect=earlier),
    )
    rule = load_default_registry().get_longest_match(STRATEGY_CLOSE_REFUSED_TOPIC)[0]
    texts: list[tuple[str, str]] = []
    for state, plan_type, plan_id in (
        ("waiting", "bracket", "plan-1"),
        ("waiting", "bracket", "plan-1"),
        ("ended", "bracket", "plan-1"),
        ("ended", "bracket", "plan-1"),
        ("ended", "trailing_stop", "plan-2"),
    ):
        notice = page.model_copy(
            update={"stop": state, "strategy_name": plan_type, "plan_public_id": plan_id}
        )
        payload = notice.to_json().encode("utf-8")
        rows = await rule.evaluate(STRATEGY_CLOSE_REFUSED_TOPIC, payload, repo, NOW)
        stored.extend(str(row.get("dedup_key")) for row in rows)
        texts.extend((row["title"], row["body"]) for row in rows)
    ended = (
        "plan for BTC-USD on kraken has ended without closing the position: "
        f"{LIVE_HALT_LATCHED}. Check the position, then set a new stop or close it by hand."
    )
    assert texts == [
        (
            "Stop waiting",
            (
                "The bracket plan for BTC-USD on kraken can't close the position yet: "
                f"{LIVE_HALT_LATCHED}. Snapper tries again while the price is beyond the stop. "
                "Check the position and the limits, or close it by hand."
            ),
        ),
        ("Stop ended", f"The bracket {ended}"),
        ("Stop ended", f"The trailing stop {ended}"),
    ]
    assert stored[1:] == [
        f"refused_reduction.stop_waiting.{scope}.plan-1.{LIVE_HALT_LATCHED}",
        f"refused_reduction.stop_ended.{scope}.plan-1",
        f"refused_reduction.stop_ended.{scope}.plan-2",
    ]
