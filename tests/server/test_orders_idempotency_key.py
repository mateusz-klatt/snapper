"""GET /api/orders exposes a plan's idempotency key only to its creator (#533).

Mobile clients persist a create's idempotency key across process death and
use it to settle a create whose outcome was unknown. Only the creator of the
parent plan may see the key; any other reader of the wallet, and any session
without a UUID public ID, gets None.
"""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.execution_plan_conflicts import execution_plan_idempotency_key_exists
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ExecutionPlan
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import OrderRow
from snapper.server.app import _orders_with_owned_keys
from snapper.server.app import create_app
from snapper.server.app import get_repository_dependency

_NOW = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
_OWNER = "0194f000-0000-7000-8000-00000000a001"
_OTHER = "0194f000-0000-7000-8000-00000000b002"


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


async def test_keys_are_attached_only_to_the_callers_orders() -> None:
    """Attach a key to each order the repository resolves for the caller.

    Given: Three orders, of which the repository resolves only the first to
        a plan the caller created,
    When: The order items are built for that caller,
    Then: Only the first carries its key, and the lookup is keyed by the
        page's order IDs and the caller's UUID public ID.
    """
    repo = AsyncMock(spec=Repository)
    repo.get_owned_idempotency_keys.return_value = {"o1": "key-own"}
    rows = [_order_row("o1", None), _order_row("o2", None), _order_row("o3", None)]
    principal = AuthPrincipal(username="alice", role=UserRole.OPERATOR, user_public_id=_OWNER)

    items = await _orders_with_owned_keys(repo, rows, principal, _NOW)

    assert [item.idempotency_key for item in items] == ["key-own", None, None]
    repo.get_owned_idempotency_keys.assert_awaited_once_with(["o1", "o2", "o3"], _OWNER, _NOW)


@pytest.mark.parametrize(
    "user_public_id",
    ["", "legacy-admin", "not-a-uuid"],
)
async def test_no_lookup_without_a_uuid_public_id(user_public_id: str) -> None:
    """Never look up keys for a session without a UUID public ID.

    ``execution_plans.created_by_user_id`` is a UUID column, so a username
    fallback would fail on PostgreSQL, and a UUID-shaped username could
    match another user's plans.

    Given: A principal whose ``user_public_id`` is blank or not a
        UUID, even with a UUID-shaped username,
    When: The order items are built,
    Then: No lookup runs and every order's key is None.
    """
    repo = AsyncMock(spec=Repository)
    principal = AuthPrincipal(username=_OTHER, role=UserRole.ADMIN, user_public_id=user_public_id)

    items = await _orders_with_owned_keys(repo, [_order_row("o1", None)], principal, _NOW)

    assert [item.idempotency_key for item in items] == [None]
    repo.get_owned_idempotency_keys.assert_not_awaited()


async def test_no_lookup_for_an_empty_page() -> None:
    """Skip the lookup when the page has no orders.

    Given: An empty page and a valid caller,
    When: The order items are built,
    Then: The result is empty and no lookup runs.
    """
    repo = AsyncMock(spec=Repository)
    principal = AuthPrincipal(username="alice", role=UserRole.OPERATOR, user_public_id=_OWNER)

    assert await _orders_with_owned_keys(repo, [], principal, _NOW) == []
    repo.get_owned_idempotency_keys.assert_not_awaited()


@pytest.mark.parametrize("query", ["", "?order_terms=0", "?order_terms=1"])
def test_orders_endpoint_returns_the_key_in_the_payload(query: str) -> None:
    """Serialise the key on GET /api/orders for the caller's own plan.

    Given: An authenticated admin whose repository reports a key for the
        plan of the live order and a paper order requesting maker-only execution,
    When: GET /api/orders is called with or without the explicit capability,
    Then: The key is preserved but only opted-in clients get the new order fields.
    """
    app = create_app()
    repo = AsyncMock(spec=Repository)
    paper = _order_row("paper", None)
    paper["mode"] = "paper"
    paper["exchange"] = "paper"
    paper["post_only"] = True
    repo.get_orders.return_value = [_order_row("o1", None), paper]
    repo.get_owned_idempotency_keys.return_value = {"o1": "key-own"}
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[require_authentication] = lambda: AuthPrincipal(
        username="admin", role=UserRole.ADMIN, user_public_id=_OWNER
    )
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    try:
        response = TestClient(app).get("/api/orders" + query)
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    live, simulated = response.json()["payload"]
    assert live["idempotency_key"] == "key-own"
    assert simulated["idempotency_key"] is None
    if query == "?order_terms=1":
        assert live["post_only"] is False
        assert live["inert_flags"] == []
        assert simulated["post_only"] is True
        assert simulated["inert_flags"] == ["post_only"]
    else:
        for item in (live, simulated):
            assert "post_only" not in item
            assert "inert_flags" not in item


async def test_execution_plan_idempotency_key_exists_matches_current_revisions() -> None:
    """Match only open revisions carrying a non-empty idempotency key.

    Given: An in-memory SQLite ``execution_plans`` table containing one current
        plan with ``key-live`` and one closed historical revision with
        ``key-closed``.
    When: :func:`execution_plan_idempotency_key_exists` is queried for
        ``key-live``, ``key-closed``, ``key-missing``, ``None``, and ``""``.
    Then: Only ``key-live`` returns ``True``.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        async with repo.engine.begin() as conn:
            await conn.run_sync(ExecutionPlan.__table__.create)
        async with repo.session() as session:
            session.add_all(
                [
                    ExecutionPlan(
                        public_id="0194f000-0000-7000-8000-00000000c001",
                        timestamp=_NOW,
                        session_id="s1",
                        sequence_id=1,
                        known_to=KNOWN_TO_MAX,
                        plan_type="manual_once",
                        created_via="api",
                        instrument_public_id="0194f000-0000-7000-8000-00000000d001",
                        exchange="kraken",
                        mode="live",
                        shard_key="shard-1",
                        wallet_public_id="0194f000-0000-7000-8000-00000000e001",
                        total_quantity=1.0,
                        side="buy",
                        params={},
                        status="active",
                        created_at=_NOW,
                        idempotency_key="key-live",
                    ),
                    ExecutionPlan(
                        public_id="0194f000-0000-7000-8000-00000000c002",
                        timestamp=_NOW,
                        session_id="s1",
                        sequence_id=2,
                        known_to=_NOW,
                        plan_type="manual_once",
                        created_via="api",
                        instrument_public_id="0194f000-0000-7000-8000-00000000d001",
                        exchange="kraken",
                        mode="live",
                        shard_key="shard-1",
                        wallet_public_id="0194f000-0000-7000-8000-00000000e001",
                        total_quantity=1.0,
                        side="buy",
                        params={},
                        status="cancelled",
                        created_at=_NOW,
                        idempotency_key="key-closed",
                    ),
                ]
            )
            await session.commit()

        assert await execution_plan_idempotency_key_exists(repo, "key-live") is True
        assert await execution_plan_idempotency_key_exists(repo, "key-closed") is False
        assert await execution_plan_idempotency_key_exists(repo, "key-missing") is False
        assert await execution_plan_idempotency_key_exists(repo, None) is False
        assert await execution_plan_idempotency_key_exists(repo, "") is False
    finally:
        await repo.engine.dispose()
