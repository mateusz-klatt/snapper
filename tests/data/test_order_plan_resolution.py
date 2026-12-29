"""Tests for resolving absent ``orders.plan_public_id`` from durable CREATE commands.

Exercises read-time resolution in ``get_orders`` and
``get_order_by_command_public_id`` without modifying ``insert_order``,
alongside end-to-end REST (``POST /api/orders`` -> ``GET /api/orders``) and MCP
(``list_orders``, ``get_order_status``) paths.
"""

import json
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import TextContent
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import ROLE_PERMISSIONS
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ExecutionPlan
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.order_plan_resolution import build_create_command_lookup_query
from snapper.data.order_plan_resolution import build_plan_evidence_lookup_query
from snapper.data.order_plan_resolution import resolve_order_plan_public_ids
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import OrderInsertRow
from snapper.mcp.tools import register_mcp_tools
from snapper.server.app import create_app
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.dependencies import get_repository_dependency
from tests.helpers.live_admission import admitting_caps_enforcer
from tests.helpers.live_admission import seed_strategy_wallet_exposure

_OWNER_USER = "0194f000-0000-7000-8000-00000000a001"
_OTHER_USER = "0194f000-0000-7000-8000-00000000b002"
_WALLET_A = "0194f000-0000-7000-8000-000000001001"
_WALLET_B = "0194f000-0000-7000-8000-000000001002"
_WALLET_PAPER = "0194f000-0000-7000-8000-000000001003"
_SYM_BTC = "0194f000-0000-7000-8000-000000002001"
_SYM_ETH = "0194f000-0000-7000-8000-000000002002"
_INST_KRAKEN_BTC = "0194f000-0000-7000-8000-000000003001"
_INST_KRAKEN_ETH = "0194f000-0000-7000-8000-000000003002"
_INST_PAPER_BTC = "0194f000-0000-7000-8000-000000003003"
_PLAN_A = "0194f000-0000-7000-8000-000000004001"
_PLAN_B = "0194f000-0000-7000-8000-000000004002"
_PLAN_EXISTING = "0194f000-0000-7000-8000-000000004099"
_PLAN_MISSING = "0194f000-0000-7000-8000-000000004404"
_CMD_CREATE_A = "0194f000-0000-7000-8000-00000000c001"
_CMD_CREATE_B = "0194f000-0000-7000-8000-00000000c002"
_CMD_CANCEL_A = "0194f000-0000-7000-8000-00000000c003"


@dataclass(frozen=True, slots=True)
class _Scope:
    """Shared venue, mode, wallet, instrument, and timestamp fixture scope."""

    wallet_public_id: str
    exchange: str
    mode: str
    instrument_public_id: str
    timestamp: datetime


def _build_rest_app(
    repo: SQLAlchemyRepository,
    principal_getter: Callable[[], AuthPrincipal],
    *,
    with_caps: bool = False,
) -> FastAPI:
    """Build a FastAPI app wired to a real SQLite repository for route tests.

    Args:
        repo: Real SQLAlchemy repository.
        principal_getter: Callable returning the active authenticated principal.
        with_caps: Whether to override the caps enforcer dependency.

    Returns:
        Configured FastAPI application instance.
    """
    app = create_app()
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[require_authentication] = principal_getter
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    if with_caps:
        app.dependency_overrides[get_caps_enforcer_dependency] = admitting_caps_enforcer
    return app


def _admin_claims() -> TokenClaims:
    """Build admin MCP token claims with full order read permissions.

    Returns:
        Active :class:`TokenClaims` for MCP tool invocation.
    """
    now = int(datetime.now(UTC).timestamp())
    return TokenClaims(
        sub=_OWNER_USER,
        username="admin",
        role=UserRole.ADMIN,
        permissions=sorted(p.value for p in ROLE_PERMISSIONS[UserRole.ADMIN]),
        exp=now + 3600,
        iat=now,
        jti="jti-test",
        sid="sid-test",
        user_public_id=_OWNER_USER,
        operator_public_ids=[],
        primary_operator_public_id="",
    )


async def _call_mcp_tool(
    repo: SQLAlchemyRepository,
    name: str,
    arguments: dict[str, object],
) -> dict[str, object]:
    """Invoke a registered MCP tool directly against a real SQLite repository.

    Args:
        repo: Real SQLAlchemy repository backing the MCP tools.
        name: Registered MCP tool name.
        arguments: JSON tool argument dictionary.

    Returns:
        Decoded JSON envelope emitted by the MCP tool.
    """
    server = MCPServer("test-order-plan-resolution")
    register_mcp_tools(
        server,
        repository_getter=lambda: repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=_admin_claims,
    )
    tool = server._tool_manager.get_tool(name)
    assert tool is not None
    raw_fn: Callable[..., Awaitable[CallToolResult]] = tool.fn
    result = await raw_fn(**arguments)
    assert isinstance(result, CallToolResult)
    first = result.content[0]
    assert isinstance(first, TextContent)
    decoded: dict[str, object] = json.loads(first.text)
    return decoded


async def _seed_catalog(repo: SQLAlchemyRepository, anchor: datetime) -> None:
    """Seed symbols, instruments, wallets, capabilities, and credentials.

    Args:
        repo: Fresh SQLite repository.
        anchor: Timestamp preceding test events.
    """
    async with repo.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=_SYM_BTC,
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="EUR",
                    asset_type="crypto",
                    created_at=anchor,
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=1,
                ),
                Symbol(
                    public_id=_SYM_ETH,
                    native_symbol="ETH-USD",
                    base="ETH",
                    quote="USD",
                    asset_type="crypto",
                    created_at=anchor,
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=2,
                ),
                Instrument(
                    public_id=_INST_KRAKEN_BTC,
                    symbol_public_id=_SYM_BTC,
                    exchange="kraken",
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=3,
                ),
                Instrument(
                    public_id=_INST_KRAKEN_ETH,
                    symbol_public_id=_SYM_ETH,
                    exchange="kraken",
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=4,
                ),
                Instrument(
                    public_id=_INST_PAPER_BTC,
                    symbol_public_id=_SYM_BTC,
                    exchange="paper",
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=5,
                ),
                SymbolExchangeCapability(
                    symbol_public_id=_SYM_BTC,
                    exchange="kraken",
                    can_trade=True,
                    can_market_data=True,
                    created_at=anchor,
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=6,
                ),
                Wallet(
                    public_id=_WALLET_A,
                    label="live-a",
                    is_paper=False,
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=7,
                ),
                Wallet(
                    public_id=_WALLET_B,
                    label="live-b",
                    is_paper=False,
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=8,
                ),
                Wallet(
                    public_id=_WALLET_PAPER,
                    label="paper-a",
                    is_paper=True,
                    timestamp=anchor,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=9,
                ),
            ]
        )
        await session.commit()


def _plan_orm(public_id: str, scope: _Scope) -> ExecutionPlan:
    """Construct an :class:`ExecutionPlan` ORM fixture with a moved child pointer.

    Args:
        public_id: Plan UUID.
        scope: Venue, mode, wallet, instrument, and timestamp fixture scope.

    Returns:
        Unsaved :class:`ExecutionPlan` ORM row.
    """
    return ExecutionPlan(
        public_id=public_id,
        timestamp=scope.timestamp,
        known_to=KNOWN_TO_MAX,
        session_id="s1",
        sequence_id=1,
        plan_type="manual_once",
        created_by_user_id=_OWNER_USER,
        created_via="api",
        instrument_public_id=scope.instrument_public_id,
        exchange=scope.exchange,
        mode=scope.mode,
        shard_key=f"{scope.exchange}:BTC-USD:{scope.mode}",
        wallet_public_id=scope.wallet_public_id,
        total_quantity=1.0,
        side="buy",
        params={"child_client_order_id": "moved-pointer-never-used"},
        status="completed",
        created_at=scope.timestamp,
        idempotency_key=f"idem-{public_id}",
    )


def _command_orm(
    public_id: str,
    client_order_id: str,
    scope: _Scope,
    plan_public_id: str | None,
    *,
    command_type: str = "create",
) -> TradeCommand:
    """Construct a :class:`TradeCommand` ORM fixture.

    Args:
        public_id: Command UUID.
        client_order_id: Client order ID echoed to the venue.
        scope: Venue, mode, wallet, instrument, and timestamp fixture scope.
        plan_public_id: Originating execution plan UUID or ``None``.
        command_type: ``create`` or ``cancel``.

    Returns:
        Unsaved :class:`TradeCommand` ORM row.
    """
    return TradeCommand(
        public_id=public_id,
        timestamp=scope.timestamp,
        known_to=KNOWN_TO_MAX,
        session_id="s1",
        sequence_id=2,
        command_type=command_type,
        shard_key=f"{scope.exchange}:BTC-USD:{scope.mode}",
        exchange=scope.exchange,
        instrument="BTC-USD",
        mode=scope.mode,
        strategy_id="manual",
        client_order_id=client_order_id,
        venue_client_id=client_order_id,
        side="buy",
        order_type="limit",
        quantity=1.0,
        price=50000.0,
        status=TradeCommandStatusEnum.CREATED,
        created_at=scope.timestamp,
        wallet_public_id=scope.wallet_public_id,
        plan_public_id=plan_public_id,
    )


def _order_insert_row(
    client_order_id: str,
    scope: _Scope,
    *,
    exchange_order_id: str = "ex-ord-1",
    plan_public_id: str | None = None,
) -> OrderInsertRow:
    """Build an :class:`OrderInsertRow` matching ``ExchangeExecutor._log_order_to_db``.

    Args:
        client_order_id: Client order ID echoed onto the order row.
        scope: Venue, mode, wallet, instrument, and timestamp fixture scope.
        exchange_order_id: Venue order ID.
        plan_public_id: Optional explicit plan UUID.

    Returns:
        Complete :class:`OrderInsertRow`.
    """
    row: OrderInsertRow = {
        "instrument_public_id": scope.instrument_public_id,
        "client_order_id": client_order_id,
        "exchange_order_id": exchange_order_id,
        "created_at": scope.timestamp,
        "side": "buy",
        "order_type": "limit",
        "price": 50000.0,
        "size": 0.25,
        "status": "open",
        "time_in_force": None,
        "mode": scope.mode,
        "session_id": "exec-1",
        "sequence_id": 10,
        "timestamp": scope.timestamp,
        "wallet_public_id": scope.wallet_public_id,
    }
    if plan_public_id is not None:
        row["plan_public_id"] = plan_public_id
    return row


def _historical_order_orm(
    public_id: str,
    client_order_id: str | None,
    scope: _Scope,
    *,
    plan_public_id: str | None = None,
    exchange_order_id: str | None = None,
) -> Order:
    """Build a persisted historical :class:`Order` ORM row bypassing ``insert_order``.

    Args:
        public_id: Order UUID.
        client_order_id: Client order ID, blank string, or ``None``.
        scope: Venue, mode, wallet, instrument, and timestamp fixture scope.
        plan_public_id: Persisted plan UUID or ``None`` to simulate pre-fix rows.
        exchange_order_id: Optional venue order ID override.

    Returns:
        Unsaved :class:`Order` ORM row.
    """
    return Order(
        public_id=public_id,
        instrument_public_id=scope.instrument_public_id,
        mode=scope.mode,
        wallet_public_id=scope.wallet_public_id,
        client_order_id=client_order_id,
        exchange_order_id=exchange_order_id if exchange_order_id is not None else f"ex-{public_id}",
        created_at=scope.timestamp,
        updated_at=None,
        timestamp=scope.timestamp,
        known_to=KNOWN_TO_MAX,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=0.25,
        filled_size=0.0,
        average_price=None,
        status="open",
        time_in_force=None,
        error=None,
        leverage=None,
        reduce_only=False,
        post_only=False,
        plan_public_id=plan_public_id,
        session_id="hist-1",
        sequence_id=1,
    )


async def _assert_mcp_surfaces(
    repo: SQLAlchemyRepository,
    *,
    expected_total: int,
    expected_plan_by_cid: dict[str, str | None],
    command_plan_checks: dict[str, str | None],
) -> None:
    """Verify MCP ``list_orders`` and ``get_order_status`` plan resolution.

    Args:
        repo: Real SQLite repository under test.
        expected_total: Expected ``total_count`` reported by ``list_orders``.
        expected_plan_by_cid: Expected ``plan_public_id`` keyed by ``client_order_id``.
        command_plan_checks: Expected ``plan_public_id`` keyed by ``command_public_id``.
    """
    mcp_list = await _call_mcp_tool(repo, "list_orders", {"limit": 10, "offset": 0})
    assert mcp_list["success"] is True
    list_details = mcp_list["details"]
    assert isinstance(list_details, dict)
    assert list_details["total_count"] == expected_total
    orders_list = list_details["orders"]
    assert isinstance(orders_list, list)
    mcp_by_cid = {row["client_order_id"]: row["plan_public_id"] for row in orders_list}
    assert mcp_by_cid == expected_plan_by_cid

    for command_public_id, expected_plan in command_plan_checks.items():
        status_env = await _call_mcp_tool(
            repo, "get_order_status", {"command_public_id": command_public_id}
        )
        assert status_env["success"] is True
        status_details = status_env["details"]
        assert isinstance(status_details, dict)
        assert status_details["order"]["plan_public_id"] == expected_plan


async def test_manual_order_rest_path_resolves_plan_public_id_on_read_without_touching_insert(
    tmp_path: Path,
) -> None:
    """Resolve plan_public_id strictly on reads across REST and MCP without touching insert_order.

    Given: A real SQLite repository seeded with a live Kraken BTC/USD instrument
        and wallet, where a manual order is submitted via ``POST /api/orders``
        with an idempotency key.
    When: The executor logs the order via ``insert_order`` without supplying
        ``plan_public_id`` (even with minor negative venue clock skew), updates
        its status, and callers read REST ``GET /api/orders``, MCP ``list_orders``,
        and MCP ``get_order_status``.
    Then: ``insert_order`` leaves the stored ``orders.plan_public_id`` as ``None``
        (never adding a lookup to the write path), while both creator and
        non-creator readers see ``plan_public_id`` (and only the creator sees
        ``idempotency_key``), and MCP ``list_orders`` and ``get_order_status``
        both surface the plan ID.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'manual_rest.db'}")
    await repo.create_all()
    await _seed_catalog(repo, datetime.now(UTC) - timedelta(hours=1))
    await seed_strategy_wallet_exposure(repo, _WALLET_A, _INST_KRAKEN_BTC)

    principal = AuthPrincipal(username="owner", role=UserRole.ADMIN, user_public_id=_OWNER_USER)
    app = _build_rest_app(repo, lambda: principal, with_caps=True)

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            create_resp = await client.post(
                "/api/orders",
                json={
                    "type": "create_order_command",
                    "session_id": "rest-s1",
                    "sequence_id": 1,
                    "public_id": "req-1",
                    "timestamp": datetime.now(UTC).isoformat(),
                    "payload": {
                        "instrument": "BTC-USD",
                        "instrument_public_id": _INST_KRAKEN_BTC,
                        "exchange": "kraken",
                        "mode": "live",
                        "side": "buy",
                        "order_type": "limit",
                        "quantity": 0.25,
                        "price": 10.0,
                        "wallet_public_id": _WALLET_A,
                        "idempotency_key": "idem-manual-1",
                    },
                },
            )
            assert create_resp.status_code == 200
            plan_payload = create_resp.json()["payload"]
            plan_public_id: str = plan_payload["public_id"]
            client_order_id: str = plan_payload["params"]["child_client_order_id"]

            async with repo.session() as session:
                cmd_public_id = (
                    await session.execute(
                        select(TradeCommand.public_id).where(
                            TradeCommand.client_order_id == client_order_id
                        )
                    )
                ).scalar_one()

            skewed_scope = _Scope(
                wallet_public_id=_WALLET_A,
                exchange="kraken",
                mode="live",
                instrument_public_id=_INST_KRAKEN_BTC,
                timestamp=datetime.now(UTC) - timedelta(seconds=2),
            )
            order_id, order_public_id = await repo.insert_order(
                **_order_insert_row(client_order_id, skewed_scope)
            )
            async with repo.session() as session:
                persisted = (
                    await session.execute(
                        select(Order).where(
                            Order.public_id == order_public_id, Order.known_to == KNOWN_TO_MAX
                        )
                    )
                ).scalar_one()
                assert persisted.plan_public_id is None

            await repo.update_order(
                order_id=order_id,
                status="closed",
                updated_at=datetime.now(UTC),
                session_id="exec-1",
                sequence_id=11,
                timestamp=datetime.now(UTC),
                filled_size=0.25,
                average_price=50000.0,
            )

            owner_orders = (await client.get("/api/orders")).json()["payload"]
            assert owner_orders[0]["plan_public_id"] == plan_public_id
            assert owner_orders[0]["idempotency_key"] == "idem-manual-1"

            principal = AuthPrincipal(
                username="other-admin", role=UserRole.ADMIN, user_public_id=_OTHER_USER
            )
            other_orders = (await client.get("/api/orders")).json()["payload"]
            assert other_orders[0]["plan_public_id"] == plan_public_id
            assert other_orders[0]["idempotency_key"] is None

        await _assert_mcp_surfaces(
            repo,
            expected_total=1,
            expected_plan_by_cid={client_order_id: plan_public_id},
            command_plan_checks={cmd_public_id: plan_public_id},
        )
    finally:
        app.dependency_overrides.clear()
        await repo.engine.dispose()


async def test_historical_null_plan_resolves_across_rest_and_mcp_with_clock_skew_and_pagination(
    tmp_path: Path,
) -> None:
    """Resolve historical null orders consistently across venue clock skew and pagination.

    Given: Two orders whose venue timestamp ``t1`` precedes their plan/command
        timestamp ``t2`` (one persisted historically with ``plan_public_id=None``
        and one stamped by ``insert_order``), a durable ``ExecutionPlan`` whose
        JSON ``child_client_order_id`` pointer moved elsewhere, a ``cancel``
        command reusing the same ``client_order_id``, and an unlinked order.
    When: Orders are read via ``GET /api/orders``, paginated ``get_orders``,
        ``get_orders_total_count``, MCP ``list_orders``, MCP ``get_order_status``
        (on both create and cancel commands), and at ``as_of=t1`` before the
        plan row's timestamp.
    Then: Both the historical null-plan order and the insert-stamped order resolve
        identically at ``as_of=t1`` and at ``now`` without altering pagination or
        row cardinality.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'historical.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=3)
    t1, t2, t3 = t0 + timedelta(minutes=10), t0 + timedelta(minutes=20), t0 + timedelta(minutes=30)
    await _seed_catalog(repo, t0)

    s1 = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t1)
    s2 = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t2)
    s3 = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t3)
    async with repo.session() as session:
        session.add_all(
            [
                _historical_order_orm("0194f000-0000-7000-8000-000000005001", "cid-hist-1", s1),
                _historical_order_orm(
                    "0194f000-0000-7000-8000-000000005002", "cid-hist-unlinked", s3
                ),
                _plan_orm(_PLAN_A, s2),
                _plan_orm(_PLAN_B, s2),
                _command_orm(_CMD_CREATE_A, "cid-hist-1", s2, _PLAN_A, command_type="create"),
                _command_orm(
                    _CMD_CREATE_B, "cid-inserted-skew", s2, _PLAN_B, command_type="create"
                ),
                _command_orm(_CMD_CANCEL_A, "cid-hist-1", s3, None, command_type="cancel"),
            ]
        )
        await session.commit()

    await repo.insert_order(
        **_order_insert_row("cid-inserted-skew", s1, exchange_order_id="ex-inserted-skew")
    )

    other = AuthPrincipal(username="admin", role=UserRole.ADMIN, user_public_id=_OTHER_USER)
    app = _build_rest_app(repo, lambda: other)
    try:
        at_venue_ts = await repo.get_orders(limit=10, offset=0, as_of=t1)
        at_venue_by_cid = {r["client_order_id"]: r["plan_public_id"] for r in at_venue_ts}
        assert at_venue_by_cid == {"cid-hist-1": _PLAN_A, "cid-inserted-skew": _PLAN_B}

        now = datetime.now(UTC)
        assert await repo.get_orders_total_count(as_of=now) == 3
        page_one = await repo.get_orders(limit=1, offset=0, as_of=now)
        page_two = await repo.get_orders(limit=2, offset=1, as_of=now)
        assert [(r["client_order_id"], r["plan_public_id"]) for r in page_one] == [
            ("cid-hist-unlinked", None)
        ]
        assert {r["client_order_id"]: r["plan_public_id"] for r in page_two} == {
            "cid-hist-1": _PLAN_A,
            "cid-inserted-skew": _PLAN_B,
        }

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            rest_resp = await client.get("/api/orders")
            assert rest_resp.status_code == 200
            by_cid = {
                r["client_order_id"]: r["plan_public_id"] for r in rest_resp.json()["payload"]
            }
            assert by_cid == {
                "cid-hist-1": _PLAN_A,
                "cid-inserted-skew": _PLAN_B,
                "cid-hist-unlinked": None,
            }

        await _assert_mcp_surfaces(
            repo,
            expected_total=3,
            expected_plan_by_cid={
                "cid-hist-1": _PLAN_A,
                "cid-inserted-skew": _PLAN_B,
                "cid-hist-unlinked": None,
            },
            command_plan_checks={
                _CMD_CREATE_A: _PLAN_A,
                _CMD_CREATE_B: _PLAN_B,
                _CMD_CANCEL_A: _PLAN_A,
            },
        )
    finally:
        app.dependency_overrides.clear()
        await repo.engine.dispose()


async def test_existing_order_plan_public_id_is_preserved_untouched(tmp_path: Path) -> None:
    """Keep any persisted ``orders.plan_public_id`` intact on insert and read.

    Given: A ``create`` command linked to ``_PLAN_A`` and an order whose
        ``plan_public_id`` is explicitly set to ``_PLAN_EXISTING``.
    When: The order is inserted via ``insert_order`` and fetched via
        ``get_orders`` and ``get_order_by_command_public_id``.
    Then: Every surface returns ``_PLAN_EXISTING`` without overwriting it.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'preserve.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=1)
    scope = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t0 + timedelta(minutes=5))
    await _seed_catalog(repo, t0)

    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _plan_orm(_PLAN_A, scope),
                    _command_orm(_CMD_CREATE_A, "cid-preserve", scope, _PLAN_A),
                ]
            )
            await session.commit()

        await repo.insert_order(
            **_order_insert_row("cid-preserve", scope, plan_public_id=_PLAN_EXISTING)
        )
        now = datetime.now(UTC)
        rows = await repo.get_orders(limit=10, offset=0, as_of=now)
        assert len(rows) == 1
        assert rows[0]["plan_public_id"] == _PLAN_EXISTING

        by_cmd = await repo.get_order_by_command_public_id(_CMD_CREATE_A, as_of=now)
        assert by_cmd is not None
        assert by_cmd["plan_public_id"] == _PLAN_EXISTING
    finally:
        await repo.engine.dispose()


async def test_paper_routed_order_matches_plan_by_stable_symbol_identity(
    tmp_path: Path,
) -> None:
    """Resolve paper-routed orders via stable symbol identity and reject mismatched symbols.

    Given: Two paper-routed execution plans whose ``instrument_public_id`` points
        to source Kraken instruments: one sharing ``_SYM_BTC`` with the persisted
        ``paper`` instrument and one pointing to ``_SYM_ETH``.
    When: Orders are inserted and read against ``_INST_PAPER_BTC`` with
        ``mode='paper'``.
    Then: The BTC-symbol plan resolves on both insert and historical null reads,
        while the ETH-symbol plan fails closed to ``None``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'paper.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=1)
    t1 = t0 + timedelta(minutes=5)
    await _seed_catalog(repo, t0)

    plan_btc_scope = _Scope(_WALLET_PAPER, "paper", "paper", _INST_KRAKEN_BTC, t1)
    plan_eth_scope = _Scope(_WALLET_PAPER, "paper", "paper", _INST_KRAKEN_ETH, t1)
    order_paper_scope = _Scope(_WALLET_PAPER, "paper", "paper", _INST_PAPER_BTC, t1)
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _plan_orm(_PLAN_A, plan_btc_scope),
                    _command_orm(_CMD_CREATE_A, "cid-paper-btc", plan_btc_scope, _PLAN_A),
                    _plan_orm(_PLAN_B, plan_eth_scope),
                    _command_orm(_CMD_CREATE_B, "cid-paper-mismatch", plan_eth_scope, _PLAN_B),
                    _historical_order_orm(
                        "0194f000-0000-7000-8000-000000005010",
                        "cid-paper-btc",
                        order_paper_scope,
                    ),
                ]
            )
            await session.commit()

        await repo.insert_order(
            **_order_insert_row(
                "cid-paper-mismatch", order_paper_scope, exchange_order_id="paper-ex-2"
            )
        )

        now = datetime.now(UTC)
        rows = await repo.get_orders(limit=10, offset=0, as_of=now)
        by_cid = {row["client_order_id"]: row["plan_public_id"] for row in rows}
        assert by_cid == {"cid-paper-btc": _PLAN_A, "cid-paper-mismatch": None}

        matched = await repo.get_order_by_command_public_id(_CMD_CREATE_A, as_of=now)
        assert matched is not None
        assert matched["plan_public_id"] == _PLAN_A
    finally:
        await repo.engine.dispose()


async def test_cross_wallet_isolation_and_same_scope_ambiguity(tmp_path: Path) -> None:
    """Isolate identical client order IDs across wallets and fail closed on ambiguity.

    Given: Wallet A and Wallet B sharing ``cid-shared`` with separate plans, a
        same-scope ``cid-ambig-null`` having both a planned and a null-plan
        ``create`` command, and a single null-plan strategy ``create`` command
        on ``cid-strategy``.
    When: Orders are inserted and read across all three client order IDs.
    Then: Wallet A and Wallet B resolve their own plans independently without
        cross-wallet leakage or false ambiguity, while ``cid-ambig-null`` and
        ``cid-strategy`` resolve to ``None``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'isolation.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=1)
    t1 = t0 + timedelta(minutes=5)
    await _seed_catalog(repo, t0)

    scope_a = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t1)
    scope_b = _Scope(_WALLET_B, "kraken", "live", _INST_KRAKEN_BTC, t1)
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _plan_orm(_PLAN_A, scope_a),
                    _plan_orm(_PLAN_EXISTING, scope_a),
                    _plan_orm(_PLAN_B, scope_b),
                    TradeCommand(
                        public_id=_CMD_CREATE_A,
                        timestamp=t0,
                        known_to=t1,
                        session_id="s1",
                        sequence_id=1,
                        command_type="create",
                        shard_key="kraken:BTC-USD:live",
                        exchange="kraken",
                        instrument="BTC-USD",
                        mode="live",
                        strategy_id="manual",
                        client_order_id="cid-shared",
                        venue_client_id="cid-shared",
                        side="buy",
                        order_type="limit",
                        quantity=1.0,
                        price=50000.0,
                        status=TradeCommandStatusEnum.CREATED,
                        created_at=t0,
                        wallet_public_id=_WALLET_A,
                        plan_public_id=_PLAN_A,
                    ),
                    _command_orm(_CMD_CREATE_A, "cid-shared", scope_a, _PLAN_A),
                    _command_orm(_CMD_CREATE_B, "cid-shared", scope_b, _PLAN_B),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c009", "cid-foreign-only", scope_b, _PLAN_B
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c010", "cid-ambig-null", scope_a, _PLAN_A
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c011", "cid-ambig-null", scope_a, None
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c013", "cid-ambig-plans", scope_a, _PLAN_A
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c014",
                        "cid-ambig-plans",
                        scope_a,
                        _PLAN_EXISTING,
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c012", "cid-strategy", scope_a, None
                    ),
                ]
            )
            await session.commit()

        for cid, scope, ex_id in (
            ("cid-shared", scope_a, "ex-shared-a"),
            ("cid-foreign-only", scope_a, "ex-foreign"),
            ("cid-ambig-null", scope_a, "ex-ambig"),
            ("cid-ambig-plans", scope_a, "ex-ambig-plans"),
            ("cid-strategy", scope_a, "ex-strat"),
        ):
            await repo.insert_order(**_order_insert_row(cid, scope, exchange_order_id=ex_id))

        now = datetime.now(UTC)
        rows = await repo.get_orders(limit=10, offset=0, as_of=now)
        by_scope = {
            (r["wallet_public_id"], r["client_order_id"]): r["plan_public_id"] for r in rows
        }
        assert by_scope == {
            (_WALLET_A, "cid-shared"): _PLAN_A,
            (_WALLET_A, "cid-foreign-only"): None,
            (_WALLET_A, "cid-ambig-null"): None,
            (_WALLET_A, "cid-ambig-plans"): None,
            (_WALLET_A, "cid-strategy"): None,
        }

        ambig_by_cmd = await repo.get_order_by_command_public_id(
            "0194f000-0000-7000-8000-00000000c010", as_of=now
        )
        assert ambig_by_cmd is not None
        assert ambig_by_cmd["plan_public_id"] is None
    finally:
        await repo.engine.dispose()


async def test_mismatched_plan_scope_missing_plan_and_blank_keys_fail_closed(
    tmp_path: Path,
) -> None:
    """Fail closed when plan metadata disagrees, plan is missing, or lookup keys are blank.

    Given: Active ``create`` commands referencing a missing plan, a plan with a
        different live instrument, a plan with a different wallet, plus orders
        with blank ``client_order_id`` or an unknown ``instrument_public_id``.
    When: Orders are inserted and read, and ``resolve_order_plan_public_ids`` is
        called with an empty key list.
    Then: Every invalid or unresolvable order stays ``plan_public_id=None`` and
        empty batch lookups return ``{}``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fail_closed.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=1)
    t1 = t0 + timedelta(minutes=5)
    await _seed_catalog(repo, t0)

    scope_btc = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t1)
    scope_eth = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_ETH, t1)
    scope_b = _Scope(_WALLET_B, "kraken", "live", _INST_KRAKEN_BTC, t1)
    scope_wrong_venue = _Scope(_WALLET_A, "paper", "paper", _INST_KRAKEN_BTC, t1)
    scope_unknown = _Scope(_WALLET_A, "kraken", "live", "0194f000-0000-7000-8000-000000003999", t1)
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _plan_orm(_PLAN_A, scope_eth),
                    _plan_orm(_PLAN_B, scope_b),
                    _plan_orm(_PLAN_EXISTING, scope_wrong_venue),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c020",
                        "cid-missing-plan",
                        scope_btc,
                        _PLAN_MISSING,
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c021",
                        "cid-wrong-inst",
                        scope_btc,
                        _PLAN_A,
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c022",
                        "cid-wrong-wallet",
                        scope_btc,
                        _PLAN_B,
                    ),
                    _command_orm(
                        "0194f000-0000-7000-8000-00000000c023",
                        "cid-wrong-venue",
                        scope_btc,
                        _PLAN_EXISTING,
                    ),
                    _historical_order_orm("0194f000-0000-7000-8000-000000005020", "", scope_eth),
                ]
            )
            await session.commit()

        for cid in (
            "cid-missing-plan",
            "cid-wrong-inst",
            "cid-wrong-wallet",
            "cid-wrong-venue",
            "",
        ):
            await repo.insert_order(
                **_order_insert_row(cid, scope_btc, exchange_order_id=f"ex-{cid or 'blank'}")
            )
        _, unknown_inst_pid = await repo.insert_order(
            **_order_insert_row(
                "cid-unknown-inst", scope_unknown, exchange_order_id="ex-unknown-inst"
            )
        )

        async with repo.session() as session:
            assert await resolve_order_plan_public_ids(session, []) == {}
            unknown_order = (
                await session.execute(select(Order).where(Order.public_id == unknown_inst_pid))
            ).scalar_one()
            assert unknown_order.plan_public_id is None

        rows = await repo.get_orders(limit=20, offset=0, as_of=datetime.now(UTC))
        assert len(rows) == 6
        assert all(row["plan_public_id"] is None for row in rows)
    finally:
        await repo.engine.dispose()


async def test_read_fallback_failure_or_timeout_still_returns_orders_without_plan(
    tmp_path: Path,
) -> None:
    """Return loaded orders without plan_public_id when the read-time plan lookup fails.

    Given: A persisted order lacking ``plan_public_id`` with a matching active
        ``create`` command and plan.
    When: ``get_orders`` and ``get_order_by_command_public_id`` run while the
        fallback lookup raises ``TimeoutError`` or encounters a real SQLite
        ``OperationalError`` (dropped ``execution_plans`` table).
    Then: Both order reads still succeed and return the order row with
        ``plan_public_id=None`` instead of failing the request.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'read_fallback_fail.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=1)
    scope = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t0 + timedelta(minutes=5))
    await _seed_catalog(repo, t0)
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _plan_orm(_PLAN_A, scope),
                    _command_orm(_CMD_CREATE_A, "cid-read-fail", scope, _PLAN_A),
                ]
            )
            await session.commit()
        await repo.insert_order(
            **_order_insert_row("cid-read-fail", scope, exchange_order_id="ex-read-fail")
        )

        now = datetime.now(UTC)
        with patch(
            "snapper.data.repository.resolve_order_plan_public_ids",
            side_effect=TimeoutError("plan lookup timed out"),
        ):
            timed_out_list = await repo.get_orders(limit=10, offset=0, as_of=now)
            assert [(r["client_order_id"], r["plan_public_id"]) for r in timed_out_list] == [
                ("cid-read-fail", None)
            ]
            timed_out_single = await repo.get_order_by_command_public_id(_CMD_CREATE_A, as_of=now)
            assert timed_out_single is not None
            assert timed_out_single["plan_public_id"] is None

        async with repo.session() as session:
            await session.execute(text("DROP TABLE execution_plans"))
            await session.commit()

        sql_fail_list = await repo.get_orders(limit=10, offset=0, as_of=now)
        assert [(r["client_order_id"], r["plan_public_id"]) for r in sql_fail_list] == [
            ("cid-read-fail", None)
        ]
        sql_fail_single = await repo.get_order_by_command_public_id(_CMD_CREATE_A, as_of=now)
        assert sql_fail_single is not None
        assert sql_fail_single["plan_public_id"] is None
    finally:
        await repo.engine.dispose()


async def test_contradicting_exchange_order_id_and_later_command_evidence_refuse_plan_link(
    tmp_path: Path,
) -> None:
    """Refuse to link when order and command disagree, including after a later command revision.

    Given: Active ``create`` commands carrying matching, conflicting, blank, and
        initially null ``exchange_order_id`` values.
    When: Orders are read before and after a later SCD2 ``TradeCommand`` revision
        records a conflicting venue order ID.
    Then: Conflicting non-blank ``exchange_order_id`` values link nothing on read
        (and a later conflicting revision immediately drops the resolved link),
        while matching or one-sided blank venue IDs resolve the plan.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ex_conflict.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=1)
    t1 = t0 + timedelta(minutes=5)
    t2 = t0 + timedelta(minutes=10)
    scope = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t1)
    scope_later = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t2)
    await _seed_catalog(repo, t0)
    try:
        cmd_conflict = _command_orm(_CMD_CREATE_A, "cid-ex-conflict", scope, _PLAN_A)
        cmd_conflict.exchange_order_id = "ex-cmd-1"
        cmd_match = _command_orm(_CMD_CREATE_B, "cid-ex-match", scope, _PLAN_A)
        cmd_match.exchange_order_id = "ex-cmd-2"
        cmd_blank = _command_orm(
            "0194f000-0000-7000-8000-00000000c030", "cid-ex-blank-cmd", scope, _PLAN_A
        )
        cmd_blank.exchange_order_id = "   "
        cmd_evolving = _command_orm(
            "0194f000-0000-7000-8000-00000000c031", "cid-ex-evolving", scope, _PLAN_A
        )
        async with repo.session() as session:
            session.add_all(
                [
                    _plan_orm(_PLAN_A, scope),
                    cmd_conflict,
                    cmd_match,
                    cmd_blank,
                    cmd_evolving,
                    _historical_order_orm(
                        "0194f000-0000-7000-8000-000000005031",
                        "cid-ex-conflict",
                        scope,
                        exchange_order_id="ex-other-venue-id",
                    ),
                ]
            )
            await session.commit()

        await repo.insert_order(
            **_order_insert_row("cid-ex-match", scope, exchange_order_id="  ex-cmd-2  ")
        )
        await repo.insert_order(
            **_order_insert_row("cid-ex-blank-cmd", scope, exchange_order_id="ex-live-3")
        )
        await repo.insert_order(
            **_order_insert_row("cid-ex-evolving", scope, exchange_order_id="ex-order-X")
        )

        now = datetime.now(UTC)
        before_update = {
            row["exchange_order_id"]: row["plan_public_id"]
            for row in await repo.get_orders(limit=20, offset=0, as_of=now)
        }
        assert before_update == {
            "ex-other-venue-id": None,
            "  ex-cmd-2  ": _PLAN_A,
            "ex-live-3": _PLAN_A,
            "ex-order-X": _PLAN_A,
        }

        async with repo.session() as session:
            old_cmd = (
                await session.execute(
                    select(TradeCommand).where(
                        TradeCommand.public_id == "0194f000-0000-7000-8000-00000000c031",
                        TradeCommand.known_to == KNOWN_TO_MAX,
                    )
                )
            ).scalar_one()
            old_cmd.known_to = t2
            new_cmd = _command_orm(
                "0194f000-0000-7000-8000-00000000c031", "cid-ex-evolving", scope_later, _PLAN_A
            )
            new_cmd.exchange_order_id = "ex-order-Y"
            session.add(new_cmd)
            await session.commit()

        after_update = {
            row["exchange_order_id"]: row["plan_public_id"]
            for row in await repo.get_orders(limit=20, offset=0, as_of=now)
        }
        assert after_update["ex-order-X"] is None

        by_cmd = await repo.get_order_by_command_public_id(_CMD_CREATE_A, as_of=now)
        assert by_cmd is not None
        assert by_cmd["plan_public_id"] is None
    finally:
        await repo.engine.dispose()


async def _seed_bulk_orders_and_plans(
    repo: SQLAlchemyRepository,
    t0: datetime,
    total: int,
) -> dict[str, str]:
    """Seed ``total`` multi-revision plans, commands, and unlinked orders.

    Args:
        repo: Real SQLite repository under test.
        t0: Base timestamp preceding all seeded rows.
        total: Number of logical plans, commands, and orders to insert.

    Returns:
        Mapping from ``client_order_id`` to its expected ``ExecutionPlan.public_id``.
    """
    expected_plans: dict[str, str] = {}
    async with repo.session() as session:
        batch_rows: list[ExecutionPlan | TradeCommand | Order] = []
        for idx in range(total):
            ts = t0 + timedelta(minutes=idx + 1)
            ts_closed = ts + timedelta(seconds=30)
            scope = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, ts_closed)
            plan_id = f"0194f000-0000-7000-8100-{idx:012x}"
            cmd_id = f"0194f000-0000-7000-8200-{idx:012x}"
            ord_id = f"0194f000-0000-7000-8300-{idx:012x}"
            cid = f"cid-bulk-{idx:04d}"
            expected_plans[cid] = plan_id

            closed_plan = _plan_orm(
                plan_id, _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, ts)
            )
            closed_plan.known_to = ts_closed
            closed_plan.status = "active"
            closed_plan.idempotency_key = f"idem-old-{idx}"
            current_plan = _plan_orm(plan_id, scope)
            current_plan.idempotency_key = f"idem-cur-{idx}"

            batch_rows.extend(
                [
                    closed_plan,
                    current_plan,
                    _command_orm(cmd_id, cid, scope, plan_id),
                    _historical_order_orm(ord_id, cid, scope),
                ]
            )
        session.add_all(batch_rows)
        await session.commit()
    return expected_plans


async def test_plan_resolution_uses_indexes_and_inlined_active_literals(tmp_path: Path) -> None:
    """Prove indexed seeks via EXPLAIN and inlined active-revision literals on PostgreSQL.

    Given: 250 historical ``ExecutionPlan`` rows (each with a closed SCD2 revision
        and a current open revision), 250 active ``create`` ``TradeCommand`` rows,
        and 250 historical ``Order`` rows persisted with ``plan_public_id=None``.
    When: A deep page of old orders is read via ``get_orders``, ``EXPLAIN QUERY PLAN``
        inspects the real lookup queries from ``order_plan_resolution``, and both
        queries are compiled for PostgreSQL without ``literal_binds``.
    Then: All paged old orders resolve their exact plans, SQLite ``EXPLAIN QUERY PLAN``
        confirms indexed ``SEARCH`` via ``ix_trade_commands_client_order_id``,
        ``ix_ep_public_id``, and ``ix_instruments_public_id`` with zero table ``SCAN``,
        and PostgreSQL SQL inlines the active sentinel literal so generic plans match
        the partial active indexes.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'explain_large.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(days=30)
    await _seed_catalog(repo, t0)
    try:
        expected_plans = await _seed_bulk_orders_and_plans(repo, t0, total=250)

        page = await repo.get_orders(limit=50, offset=180, as_of=datetime.now(UTC))
        assert len(page) == 50
        for row in page:
            assert row["plan_public_id"] == expected_plans[row["client_order_id"]]

        sample_cids = [f"cid-bulk-{i:04d}" for i in range(10)]
        sample_plans = [f"0194f000-0000-7000-8100-{i:012x}" for i in range(10)]
        cmd_query = build_create_command_lookup_query(
            sample_cids, [_WALLET_A], ["kraken"], ["live"]
        )
        plan_query = build_plan_evidence_lookup_query(sample_plans)

        pg_dialect = postgresql.dialect()
        pg_cmd_sql = str(
            cmd_query.compile(dialect=pg_dialect, compile_kwargs={"render_postcompile": True})
        )
        pg_plan_sql = str(
            plan_query.compile(dialect=pg_dialect, compile_kwargs={"render_postcompile": True})
        )
        assert "9999-12-31" in pg_cmd_sql
        assert "9999-12-31" in pg_plan_sql
        assert "execution_plans.known_to = %" not in pg_plan_sql
        assert "instruments.known_to = %" not in pg_plan_sql

        async with repo.engine.connect() as conn:
            cmd_sql = str(
                cmd_query.compile(
                    dialect=repo.engine.dialect, compile_kwargs={"literal_binds": True}
                )
            )
            plan_sql = str(
                plan_query.compile(
                    dialect=repo.engine.dialect, compile_kwargs={"literal_binds": True}
                )
            )
            cmd_plan_details = [
                str(r[3])
                for r in (await conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {cmd_sql}")).all()
            ]
            ep_plan_details = [
                str(r[3])
                for r in (await conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {plan_sql}")).all()
            ]

        assert any(
            "SEARCH trade_commands USING INDEX ix_trade_commands_client_order_id" in d
            for d in cmd_plan_details
        )
        assert not any("SCAN " in d for d in cmd_plan_details)
        assert any(
            "SEARCH execution_plans USING INDEX ix_ep_public_id" in d for d in ep_plan_details
        )
        assert any(
            "SEARCH instruments USING INDEX ix_instruments_public_id" in d for d in ep_plan_details
        )
        assert not any("SCAN " in d for d in ep_plan_details)
    finally:
        await repo.engine.dispose()


async def test_submit_commands_resolve_when_sole_and_block_ambiguous_create(
    tmp_path: Path,
) -> None:
    """Count SUBMIT alongside CREATE so sole submits resolve and collisions fail closed.

    Given: Three orders with ``plan_public_id=None`` in the same live wallet and market:
        (1) one backed solely by a ``submit`` command carrying ``plan_sole``,
        (2) one backed by a ``submit`` command without a plan colliding with a waiting
            ``create`` command for ``plan_other`` with ``exchange_order_id=None``, and
        (3) one backed by both a ``submit`` command for ``plan_sole`` and a ``create``
            command for ``plan_other``.
    When: Orders are read via ``get_orders``.
    Then: The sole ``submit`` order resolves ``plan_sole`` while both ``submit``+``create``
        collisions return ``plan_public_id=None``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'submit_ambiguity.db'}")
    await repo.create_all()
    t0 = datetime.now(UTC) - timedelta(hours=2)
    await _seed_catalog(repo, t0)
    try:
        scope = _Scope(_WALLET_A, "kraken", "live", _INST_KRAKEN_BTC, t0 + timedelta(minutes=1))
        plan_sole = "0194f000-0000-7000-8000-000000009001"
        plan_other = "0194f000-0000-7000-8000-000000009002"
        async with repo.session() as session:
            p_sole = _plan_orm(plan_sole, scope)
            p_sole.idempotency_key = "idem-submit-sole"
            p_other = _plan_orm(plan_other, scope)
            p_other.idempotency_key = "idem-submit-other"

            cmd_sole_submit = _command_orm(
                "0194f000-0000-7000-8000-000000009101",
                "cid-submit-sole",
                scope,
                plan_sole,
                command_type="submit",
            )
            cmd_submit_no_plan = _command_orm(
                "0194f000-0000-7000-8000-000000009102",
                "cid-submit-vs-waiting-create",
                scope,
                None,
                command_type="submit",
            )
            cmd_waiting_create = _command_orm(
                "0194f000-0000-7000-8000-000000009103",
                "cid-submit-vs-waiting-create",
                scope,
                plan_other,
                command_type="create",
            )
            cmd_waiting_create.exchange_order_id = None

            cmd_submit_with_plan = _command_orm(
                "0194f000-0000-7000-8000-000000009104",
                "cid-submit-vs-create-both-plans",
                scope,
                plan_sole,
                command_type="submit",
            )
            cmd_create_with_plan = _command_orm(
                "0194f000-0000-7000-8000-000000009105",
                "cid-submit-vs-create-both-plans",
                scope,
                plan_other,
                command_type="create",
            )

            ord_sole = _historical_order_orm(
                "0194f000-0000-7000-8000-000000009201", "cid-submit-sole", scope
            )
            ord_collision_no_plan = _historical_order_orm(
                "0194f000-0000-7000-8000-000000009202", "cid-submit-vs-waiting-create", scope
            )
            ord_collision_both = _historical_order_orm(
                "0194f000-0000-7000-8000-000000009203", "cid-submit-vs-create-both-plans", scope
            )

            session.add_all(
                [
                    p_sole,
                    p_other,
                    cmd_sole_submit,
                    cmd_submit_no_plan,
                    cmd_waiting_create,
                    cmd_submit_with_plan,
                    cmd_create_with_plan,
                    ord_sole,
                    ord_collision_no_plan,
                    ord_collision_both,
                ]
            )
            await session.commit()

        rows = {
            row["client_order_id"]: row["plan_public_id"]
            for row in await repo.get_orders(limit=20, offset=0, as_of=datetime.now(UTC))
        }
        assert rows["cid-submit-sole"] == plan_sole
        assert rows["cid-submit-vs-waiting-create"] is None
        assert rows["cid-submit-vs-create-both-plans"] is None
    finally:
        await repo.engine.dispose()
