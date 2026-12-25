"""Tests for the recipients of rejected orders that have no user."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.margin_warning import MarginWarningRule
from snapper.application.notify.rules.order_rejected import OrderRejectedRule
from snapper.application.notify.rules.rejection_audience import REFUSED_REDUCTION_WINDOW_SECONDS
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.types import ExecutionMode
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSide
from snapper.messaging.schemas.data import OrderData

NOW = datetime(2026, 12, 18, 18, 0, tzinfo=UTC)
TOPIC = "orders.events.kraken.BTC-USD.rejected"
KEY = "refused_reduction.final.wallet-1.kraken.BTC-USD"


@dataclass(frozen=True)
class _Terms:
    """Terms of a refused order, by default a live cash sell."""

    exchange: OrderExchange = "kraken"
    mode: ExecutionMode = "live"
    side: TradeSide = "sell"
    leverage: int | None = None
    reduce_only: bool = False
    instrument: str = "BTC-USD"


def _rejected(
    terms: _Terms = _Terms(),
    *,
    wallet: str = "wallet-1",
    reason: str = LIVE_HALT_REDUCTION_UNPROVEN,
) -> bytes:
    """Build the rejection of a strategy order, which carries no user."""
    return (
        OrderData(
            session_id="s1",
            sequence_id=1,
            public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
            timestamp=NOW,
            client_order_id="strategy-order",
            instrument=terms.instrument,
            exchange=terms.exchange,
            mode=terms.mode,
            side=terms.side,
            status="rejected",
            order_type="market",
            size=0.2,
            filled_size=0.0,
            reason=reason,
            created_at=NOW,
            leverage=terms.leverage,
            reduce_only=terms.reduce_only,
            wallet_public_id=wallet,
            operator_public_id="strategy-desk",
            user_public_id=None,
        )
        .to_json()
        .encode("utf-8")
    )


def _repo(*, owners: list[str], observers: list[str], notified: list[str]) -> MagicMock:
    """Build a repository with one owning desk and the given earlier recipients."""

    async def earlier(
        *, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[dict[str, str]]:
        """Return an earlier alert for the users who already got one."""
        assert dedup_key == KEY
        assert since == NOW - timedelta(seconds=REFUSED_REDUCTION_WINDOW_SECONDS)
        return [{"public_id": "earlier"}] if user_public_id in notified else []

    return MagicMock(
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=owners),
        list_users_with_permission=AsyncMock(return_value=observers),
        list_alert_events_with_dedup_key=AsyncMock(side_effect=earlier),
    )


@pytest.mark.parametrize(
    ("rule", "reason"),
    [
        (OrderRejectedRule(), LIVE_HALT_REDUCTION_UNPROVEN),
        (MarginWarningRule(), "Insufficient funds"),
    ],
    ids=["order_rejected", "margin_warning"],
)
async def test_refused_strategy_close_notifies_the_wallet_owners(
    rule: AlertRule, reason: str
) -> None:
    """Tell the owners that a strategy's live close did not happen.

    Given: A refused live cash sell without a user, in a wallet with two owners.
    When: The rule that covers the reason evaluates the event.
    Then: Each owner gets a safety-critical alert with the reason, scoped to their desk.
    """
    repo = _repo(owners=["owner-1", "owner-2"], observers=["admin"], notified=[])
    rows = await rule.evaluate(TOPIC, _rejected(reason=reason), repo, NOW)
    assert [(row["user_public_id"], row.get("operator_public_id")) for row in rows] == [
        ("owner-1", "desk-1"),
        ("owner-2", "desk-1"),
    ]
    for row in rows:
        assert row["alert_type"] == rule.alert_type
        assert row.get("is_safety_critical") is True
        assert row.get("dedup_key") == KEY
        assert reason in row["body"]
    repo.list_users_with_permission.assert_not_awaited()


async def test_repeated_refusals_of_one_close_are_spaced() -> None:
    """Keep retries with new order ids from paging every time.

    Given: One of two owners was notified about this close within 15 minutes.
    When: A retry is refused.
    Then: Only the other owner is notified.
    """
    repo = _repo(owners=["owner-1", "owner-2"], observers=[], notified=["owner-1"])
    rows = await OrderRejectedRule().evaluate(TOPIC, _rejected(), repo, NOW)
    assert [row["user_public_id"] for row in rows] == ["owner-2"]


@pytest.mark.parametrize("wallet", ["wallet-1", ""], ids=["no owners", "no wallet"])
@pytest.mark.parametrize("observers", [["admin"], []], ids=["observer", "nobody"])
async def test_close_without_owners_falls_back_to_system_observers(
    wallet: str, observers: list[str]
) -> None:
    """Never drop a refused close only because its wallet has no owner.

    Given: A refused live close whose wallet is unknown or has no owner.
    When: The rule evaluates the event.
    Then: Every user who may read the system status is notified, if there is one.
    """
    repo = _repo(owners=[], observers=observers, notified=[])
    repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
    rows = await OrderRejectedRule().evaluate(TOPIC, _rejected(wallet=wallet), repo, NOW)
    assert [(row["user_public_id"], row.get("operator_public_id")) for row in rows] == [
        (observer, None) for observer in observers
    ]


@pytest.mark.parametrize(
    ("terms", "notifies"),
    [
        (_Terms(side="buy"), False),
        (_Terms(leverage=2), False),
        (_Terms(exchange="paper"), False),
        (_Terms(mode="paper"), False),
        (_Terms(exchange="kraken_futures"), False),
        (_Terms(instrument="EUR-USD"), False),
        (_Terms(exchange="kraken_futures", instrument="EUR-USD", side="buy"), False),
        (_Terms(instrument="EUR-USD", side="buy"), True),
        (_Terms(side="buy", leverage=2, reduce_only=True), True),
        (_Terms(exchange="kraken_futures", side="buy", reduce_only=True), True),
    ],
    ids=[
        "cash buy",
        "margin entry",
        "paper venue",
        "paper mode",
        "futures entry",
        "cash sell of euros",
        "futures buy of eur pair without reduce_only",
        "cash buy closing sold eur pair",
        "margin cover",
        "futures cover",
    ],
)
async def test_only_possible_live_reductions_notify(terms: _Terms, notifies: bool) -> None:
    """Stay silent about refused entries and paper orders of strategies.

    Given: A refused strategy order.
    When: The rule evaluates the event.
    Then: It notifies only if the order could reduce a live position.
    """
    repo = _repo(owners=["owner-1"], observers=["admin"], notified=[])
    repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
    rows = await OrderRejectedRule().evaluate(TOPIC, _rejected(terms), repo, NOW)
    assert bool(rows) is notifies


@pytest.mark.parametrize(
    ("rule", "reason"),
    [
        (OrderRejectedRule(), LIVE_HALT_REDUCTION_UNPROVEN),
        (MarginWarningRule(), "Insufficient funds"),
    ],
    ids=["order_rejected", "margin_warning"],
)
async def test_refused_eur_pair_closing_buy_notifies_wallet_owners(
    rule: AlertRule, reason: str
) -> None:
    """Page wallet owners when a live Kraken Spot cash buy closing EUR-USD is refused.

    Given: A refused live Kraken Spot cash buy of EUR-USD without a user.
    When: OrderRejectedRule or MarginWarningRule evaluates the rejection event.
    Then: Wallet owners receive a safety-critical alert keyed to EUR-USD reduction.
    """
    repo = _repo(owners=["owner-1", "owner-2"], observers=["admin"], notified=[])
    repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
    rows = await rule.evaluate(
        "orders.events.kraken.EUR-USD.rejected",
        _rejected(_Terms(instrument="EUR-USD", side="buy"), reason=reason),
        repo,
        NOW,
    )
    assert [(row["user_public_id"], row.get("operator_public_id")) for row in rows] == [
        ("owner-1", "desk-1"),
        ("owner-2", "desk-1"),
    ]
    for row in rows:
        assert row["is_safety_critical"] is True
        assert row["dedup_key"] == "refused_reduction.final.wallet-1.kraken.EUR-USD"
        assert reason in row["body"]
