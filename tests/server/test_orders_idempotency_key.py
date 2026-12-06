"""GET /api/orders exposes a plan's idempotency key only to its creator (#533).

Mobile clients persist a create's idempotency key across process death and
use it to settle a create whose outcome was unknown. Only the creator of the
parent plan may see the key; any other reader of the wallet gets None.
"""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import Repository
from snapper.data.repository_types import OrderRow
from snapper.server.app import _orders_with_owned_keys
from snapper.server.app import create_app
from snapper.server.app import get_repository_dependency

_NOW = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)


def _order_row(public_id: str, plan_public_id: str | None) -> OrderRow:
    """Build an order row linked to an optional parent plan.

    Args:
        public_id: Order public ID.
        plan_public_id: Parent plan public ID, or None for a strategy order.

    Returns:
        A complete ``OrderRow``.
    """
    return OrderRow(
        public_id=public_id,
        timestamp=_NOW,
        session_id="s1",
        sequence_id=1,
        instrument="BTC/USD",
        exchange="kraken",
        mode="live",
        client_order_id=f"cid-{public_id}",
        exchange_order_id=None,
        created_at=_NOW,
        updated_at=None,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        filled_size=0.0,
        average_price=None,
        status="open",
        time_in_force=None,
        error=None,
        leverage=None,
        reduce_only=False,
        wallet_public_id="wallet-1",
        operator_public_id=None,
        plan_public_id=plan_public_id,
    )


async def test_keys_are_attached_only_to_the_callers_plans() -> None:
    """Attach a key to each order whose plan the caller created, None elsewhere.

    Given: Three orders: one on the caller's keyed plan, one on another
        plan, and one without a plan,
    When: The order items are built for that caller,
    Then: Only the first carries its key, and the lookup is scoped to the
        caller's public ID and the listed plan IDs.
    """
    repo = AsyncMock(spec=Repository)
    repo.get_owned_idempotency_keys.return_value = {"plan-own": "key-own"}
    rows = [
        _order_row("o1", "plan-own"),
        _order_row("o2", "plan-other"),
        _order_row("o3", None),
    ]
    principal = AuthPrincipal(username="alice", role=UserRole.OPERATOR, user_public_id="user-a")

    items = await _orders_with_owned_keys(repo, rows, principal, _NOW)

    assert [item.idempotency_key for item in items] == ["key-own", None, None]
    repo.get_owned_idempotency_keys.assert_awaited_once_with(
        ["plan-own", "plan-other"], "user-a", _NOW
    )


async def test_owner_falls_back_to_the_username_like_the_create_route() -> None:
    """Use the username as the creator identity when the principal has no public ID.

    Given: A principal without ``user_public_id``,
    When: The order items are built,
    Then: The lookup uses the username, the same fallback the create route
        stores in ``created_by_user_id``.
    """
    repo = AsyncMock(spec=Repository)
    repo.get_owned_idempotency_keys.return_value = {}
    principal = AuthPrincipal(username="legacy-admin", role=UserRole.ADMIN)

    await _orders_with_owned_keys(repo, [_order_row("o1", "plan-1")], principal, _NOW)

    repo.get_owned_idempotency_keys.assert_awaited_once_with(["plan-1"], "legacy-admin", _NOW)


def test_orders_endpoint_returns_the_key_in_the_payload() -> None:
    """Serialise the key on GET /api/orders for the caller's own plan.

    Given: An authenticated admin whose repository reports a key for the
        plan of the only order,
    When: GET /api/orders is called,
    Then: The payload row carries that ``idempotency_key``.
    """
    app = create_app()
    repo = AsyncMock(spec=Repository)
    repo.get_orders.return_value = [_order_row("o1", "plan-own")]
    repo.get_owned_idempotency_keys.return_value = {"plan-own": "key-own"}
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[require_authentication] = lambda: AuthPrincipal(
        username="admin", role=UserRole.ADMIN, user_public_id="user-a"
    )
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    try:
        response = TestClient(app).get("/api/orders")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.json()["payload"][0]["idempotency_key"] == "key-own"
