"""Regression tests pinning the cumulative scope of position ``realized_pnl`` (#1253)."""

import json
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from uuid import uuid7

import httpx
import pytest
from fastapi import FastAPI
from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import TextContent

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.trade.trade_service import TradeService
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PositionCycleInsertRow
from snapper.data.repository_types import PositionProjectionUpsertRow
from snapper.data.repository_types import VenueEventRow
from snapper.mcp.oauth.scopes import SNAPPER_ACCOUNT_READ
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.tools import register_mcp_tools
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import PositionData
from snapper.server.app import create_app
from snapper.server.app import get_repository_dependency
from tests.mcp.raw_dispatch import call_raw_tool

_T0 = datetime(2026, 12, 1, 9, 50, tzinfo=UTC)
_T1 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
_T2 = datetime(2026, 12, 1, 10, 10, tzinfo=UTC)
_T3 = datetime(2026, 12, 1, 10, 20, tzinfo=UTC)
_T4 = datetime(2026, 12, 1, 10, 30, tzinfo=UTC)
_T5 = datetime(2026, 12, 1, 10, 40, tzinfo=UTC)
_SCOPES = (SNAPPER_READ, SNAPPER_ACCOUNT_READ)


class _NoopPublisher:
    """Minimal typed publisher double for coordinator fill-path tests."""

    async def send(self, topic: str, data: object) -> None:
        """Accept outbound publish requests without network I/O."""
        return None


@dataclass
class _Harness:
    """Seeded repository, wallets, trade service, and event counters for #1253."""

    repo: SQLAlchemyRepository
    service: TradeService
    operator_id: str
    live_wallet_a: str
    live_wallet_b: str
    paper_wallet: str
    instrument_id: str
    session_id: str
    event_seq: int = 0
    open_cycles: dict[str, str] | None = None

    def next_seq(self) -> int:
        """Return the next monotonic event and sequence number."""
        self.event_seq += 1
        return self.event_seq

    def cycle_map(self) -> dict[str, str]:
        """Return the active cycle ID registry keyed by shard key."""
        if self.open_cycles is None:
            self.open_cycles = {}
        return self.open_cycles


@dataclass(frozen=True)
class _FillSpec:
    """Synthetic fill input applied through coordinator or TradeService."""

    wallet_id: str
    mode: str
    side: str
    size: float
    price: float
    fee: float
    at: datetime


def _uuid() -> str:
    """Return a fresh UUID7 string."""
    return str(uuid7())


async def _noop_lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    """Disable FastAPI lifespan hooks during direct repository route tests."""
    yield


def _grant(operator_id: str, wallet_id: str, instrument_id: str) -> WalletOperatorScopeGrant:
    """Build an operator-to-wallet instrument grant."""
    return WalletOperatorScopeGrant(
        operator_public_id=operator_id,
        wallet_public_id=wallet_id,
        granted_by_user_public_id=_uuid(),
        scope_kind="instrument",
        instrument_public_id=instrument_id,
        underlying_public_id=None,
        timestamp=_T0,
        session_id=_uuid(),
        sequence_id=1,
    )


async def _build_harness(tmp_path: Path) -> _Harness:
    """Seed SQLite with two live wallets, one paper wallet, and ETH-USD."""
    repo = SQLAlchemyRepository(
        f"sqlite+aiosqlite:///{(tmp_path / 'realized_scope.db').as_posix()}"
    )
    await repo.create_all()
    live_a = (await repo.create_wallet("Live A", None, False, _uuid(), 1, _T0))["public_id"]
    live_b = (await repo.create_wallet("Live B", None, False, _uuid(), 2, _T0))["public_id"]
    paper = (await repo.create_wallet("Paper", None, True, _uuid(), 3, _T0))["public_id"]
    operator_id = _uuid()
    symbol_id = _uuid()
    instrument_id = _uuid()
    async with repo.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=symbol_id,
                    native_symbol="ETH-USD",
                    base="ETH",
                    quote="USD",
                    asset_type="crypto",
                    created_at=_T0,
                    timestamp=_T0,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
                Instrument(
                    public_id=instrument_id,
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    source_exchange=None,
                    requires_ai_review=False,
                    timestamp=_T0,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
                _grant(operator_id, live_a, instrument_id),
                _grant(operator_id, live_b, instrument_id),
                _grant(operator_id, paper, instrument_id),
            ]
        )
        await session.commit()
    return _Harness(
        repo=repo,
        service=TradeService(),
        operator_id=operator_id,
        live_wallet_a=live_a,
        live_wallet_b=live_b,
        paper_wallet=paper,
        instrument_id=instrument_id,
        session_id=_uuid(),
    )


def _shard_key(wallet_id: str, mode: str) -> str:
    """Build a deterministic shard key for one wallet and mode."""
    short = wallet_id.replace("-", "")[-12:]
    return f"kraken.ETH-USD.{mode}.w{short}"


def _build_coordinator_and_engine(
    harness: _Harness, wallet_id: str
) -> tuple[TraderCoordinator, TradingEngineService]:
    """Wire a real ``TraderCoordinator`` and ``TradingEngineService`` against SQLite."""
    coordinator = TraderCoordinator()
    coordinator.repository = harness.repo
    short = wallet_id.replace("-", "")[-12:]
    coordinator._wallet_short_to_id[short] = wallet_id
    engine = TradingEngineService(
        instrument="ETH-USD",
        execution_socket=cast(MessagePublisher, _NoopPublisher()),
        cfg=EngineConfigModel(initial_cash=10_000.0),
        instrument_specs={"ETH-USD": {"public_id": harness.instrument_id}},
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=wallet_id,
        operator_public_id=harness.operator_id,
    )
    coordinator.engines[engine._shard_key] = engine
    coordinator._register_engine_for_lookup(engine)
    return coordinator, engine


async def _deliver_coordinator_fill(
    harness: _Harness,
    coordinator: TraderCoordinator,
    engine: TradingEngineService,
    fill: _FillSpec,
) -> str | None:
    """Persist durable order/fill witnesses and drive the real coordinator fill path.

    Args:
        harness: Seeded repository harness.
        coordinator: Production ``TraderCoordinator`` under test.
        engine: Registered ``TradingEngineService`` owning the shard.
        fill: Synthetic fill input to deliver.

    Returns:
        Active ``position_cycle_public_id`` stored by the coordinator, or ``None``.
    """
    seq = harness.next_seq()
    cid = f"cli-{seq}"
    ex_oid = f"ord-{seq}"
    vcid = f"vcli-{seq}"
    exec_id = f"exec-{seq}"
    async with harness.repo.session() as session:
        session.add_all(
            [
                Order(
                    instrument_public_id=harness.instrument_id,
                    mode="live",
                    wallet_public_id=fill.wallet_id,
                    operator_public_id=harness.operator_id,
                    client_order_id=cid,
                    exchange_order_id=ex_oid,
                    created_at=fill.at,
                    updated_at=fill.at,
                    side=fill.side,
                    order_type="market",
                    price=fill.price,
                    size=fill.size,
                    status="filled",
                    filled_size=fill.size,
                    average_price=fill.price,
                    leverage=None,
                    timestamp=fill.at,
                    session_id=harness.session_id,
                    sequence_id=seq,
                ),
                VenueEvent(
                    event_type="fill_observed",
                    shard_key=engine._shard_key,
                    wallet_public_id=fill.wallet_id,
                    command_public_id=None,
                    exchange="kraken",
                    instrument="ETH-USD",
                    mode="live",
                    exchange_order_id=ex_oid,
                    client_order_id=cid,
                    venue_client_id=vcid,
                    side=fill.side,
                    status="filled",
                    fill_price=fill.price,
                    fill_size=fill.size,
                    cum_fill_size=fill.size,
                    fee=fill.fee,
                    fee_asset="USD",
                    exec_id=exec_id,
                    trade_id=exec_id,
                    error=None,
                    venue_timestamp=fill.at,
                    received_at=fill.at,
                    timestamp=fill.at,
                    session_id=harness.session_id,
                    sequence_id=seq,
                ),
            ]
        )
        await session.commit()
    execution = ExecutionData(
        public_id=_uuid(),
        timestamp=fill.at,
        session_id=harness.session_id,
        sequence_id=seq,
        trade_id=exec_id,
        exchange_order_id=ex_oid,
        client_order_id=cid,
        wallet_public_id=fill.wallet_id,
        instrument="ETH-USD",
        exchange=ExchangeEnum.KRAKEN,
        side=TradeSideEnum(fill.side),
        size=fill.size,
        price=fill.price,
        last_size=fill.size,
        last_price=fill.price,
        fee=fill.fee,
        fee_asset="USD",
        status=FillStatusEnum.FILLED,
        executed_at=fill.at,
    )
    await coordinator._handle_execution_fill("orders.events.kraken.ETH-USD.executed", execution)
    open_cycle = await harness.repo.get_open_position_cycle(
        engine._shard_key, as_of=datetime.now(UTC)
    )
    return None if open_cycle is None else open_cycle["public_id"]


def _venue_fill_event(harness: _Harness, fill: _FillSpec, seq: int) -> VenueEventRow:
    """Build a fill ``VenueEventRow`` accepted by ``TradeService``."""
    return {
        "id": seq,
        "public_id": _uuid(),
        "timestamp": fill.at,
        "session_id": harness.session_id,
        "sequence_id": seq,
        "event_type": "fill_observed",
        "shard_key": _shard_key(fill.wallet_id, fill.mode),
        "wallet_public_id": fill.wallet_id,
        "command_public_id": None,
        "exchange": "kraken",
        "instrument": "ETH-USD",
        "mode": fill.mode,
        "exchange_order_id": f"ord-{seq}",
        "client_order_id": f"cli-{seq}",
        "venue_client_id": f"vcli-{seq}",
        "side": fill.side,
        "status": "filled",
        "fill_price": fill.price,
        "fill_size": fill.size,
        "cum_fill_size": fill.size,
        "fee": fill.fee,
        "fee_asset": "USD",
        "exec_id": f"exec-{seq}",
        "trade_id": f"trade-{seq}",
        "error": None,
        "venue_timestamp": fill.at,
        "received_at": fill.at,
    }


async def _apply_and_project(harness: _Harness, fill: _FillSpec) -> str | None:
    """Apply one fill through ``TradeService`` and project cycles and positions.

    Args:
        harness: Seeded test harness.
        fill: Synthetic fill specification.

    Returns:
        Active ``position_cycle_public_id`` after the fill, or ``None`` when flat.
    """
    shard = _shard_key(fill.wallet_id, fill.mode)
    prev_qty = harness.service.get_position(shard).position_qty
    seq = harness.next_seq()
    harness.service.apply_venue_event(_venue_fill_event(harness, fill, seq))
    pos = harness.service.get_position(shard)
    cycles = harness.cycle_map()
    if prev_qty == 0.0 and pos.position_qty != 0.0:
        cycle_row: PositionCycleInsertRow = {
            "instrument_public_id": harness.instrument_id,
            "exchange": "kraken",
            "mode": fill.mode,
            "shard_key": shard,
            "wallet_public_id": fill.wallet_id,
            "operator_public_id": harness.operator_id,
            "direction": "long" if pos.position_qty > 0.0 else "short",
            "max_qty": abs(pos.position_qty),
            "status": "open",
            "opened_at": fill.at,
            "closed_at": None,
            "opening_command_public_id": None,
            "closing_command_public_id": None,
            "session_id": harness.session_id,
            "sequence_id": seq,
            "timestamp": fill.at,
        }
        _, cycle_id = await harness.repo.insert_position_cycle(cycle_row)
        cycles[shard] = cycle_id
    elif prev_qty != 0.0 and pos.position_qty == 0.0:
        closing_cycle = cycles.pop(shard)
        await harness.repo.close_position_cycle(
            cycle_public_id=closing_cycle,
            closed_at=fill.at,
            closing_command_public_id=None,
            bus_time=fill.at,
            session_id=harness.session_id,
            sequence_id=seq,
        )
    if pos.position_qty == 0.0:
        await harness.repo.close_position_projection(
            instrument_public_id=harness.instrument_id,
            mode=fill.mode,
            wallet_public_id=fill.wallet_id,
            bus_time=fill.at,
        )
        return None
    projection: PositionProjectionUpsertRow = {
        "instrument_public_id": harness.instrument_id,
        "mode": fill.mode,
        "wallet_public_id": fill.wallet_id,
        "quantity": pos.position_qty,
        "average_price": pos.entry_price,
        "unrealized_pnl": 0.0,
        "realized_pnl": pos.realized_pnl,
        "mark_price": fill.price,
        "marked_at": fill.at,
        "source_venue_event_id": seq,
        "bus_time": fill.at,
        "session_id": harness.session_id,
        "sequence_id": seq,
    }
    await harness.repo.upsert_position_projection(projection)
    return cycles.get(shard)


def _operator_claims(operator_id: str) -> TokenClaims:
    """Build operator MCP claims with read-positions and read-account-state scopes."""
    now = int(datetime.now(UTC).timestamp())
    user_id = _uuid()
    return TokenClaims(
        sub=user_id,
        username="operator-test",
        role=UserRole.OPERATOR,
        permissions=sorted(item.value for item in permissions_for_oauth_scopes(_SCOPES)),
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        exp=now + 3600,
        iat=now,
        jti="jti-1253",
        sid="sid-1253",
        user_public_id=user_id,
        operator_public_ids=[operator_id],
    )


def _mcp_server(harness: _Harness) -> MCPServer[None]:
    """Build an MCP server bound to the seeded SQLite repository."""
    server: MCPServer[None] = MCPServer("realized-scope-test")
    claims = _operator_claims(harness.operator_id)
    register_mcp_tools(
        server,
        repository_getter=lambda: harness.repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: claims,
    )
    return server


async def _call_mcp(server: MCPServer[None], tool_name: str, args: dict[str, object]) -> JsonObject:
    """Invoke one MCP tool and decode its JSON envelope details."""
    result = await call_raw_tool(server, tool_name, args)
    assert isinstance(result, CallToolResult)
    content = result.content[0]
    assert isinstance(content, TextContent)
    envelope = cast(JsonObject, json.loads(content.text))
    assert envelope["success"] is True, envelope
    return cast(JsonObject, envelope["details"])


async def _rest_positions(
    harness: _Harness,
    *,
    wallet_id: str,
    as_of: datetime | None = None,
) -> list[JsonObject]:
    """Query ``GET /api/positions`` through an async ASGI client."""
    app = create_app()
    app.router.lifespan_context = _noop_lifespan

    def skip_csrf() -> None:
        return None

    def auth_principal() -> AuthPrincipal:
        return AuthPrincipal(username="admin", role=UserRole.ADMIN)

    app.dependency_overrides[validate_csrf_token] = skip_csrf
    app.dependency_overrides[require_authentication] = auth_principal
    app.dependency_overrides[get_repository_dependency] = lambda: harness.repo
    params: dict[str, str] = {"wallet_public_id": wallet_id}
    if as_of is not None:
        params["as_of"] = as_of.isoformat()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/api/positions", params=params)
    assert response.status_code == 200, response.text
    body = cast(JsonObject, response.json())
    return cast(list[JsonObject], body["payload"])


async def _assert_all_surfaces(
    harness: _Harness,
    server: MCPServer[None],
    wallet_id: str,
    expected: tuple[float, float, str],
) -> None:
    """Assert quantity, cumulative realized PnL, and cycle ID across all surfaces."""
    expected_qty, expected_realized, expected_cycle = expected
    now = datetime.now(UTC)
    repo_rows = await harness.repo.get_positions(as_of=now, wallet_public_ids=[wallet_id])
    assert len(repo_rows) == 1
    assert repo_rows[0]["quantity"] == pytest.approx(expected_qty)
    assert repo_rows[0]["realized_pnl"] == pytest.approx(expected_realized)
    assert repo_rows[0]["position_cycle_public_id"] == expected_cycle

    rest_rows = await _rest_positions(harness, wallet_id=wallet_id)
    assert len(rest_rows) == 1
    assert rest_rows[0]["quantity"] == pytest.approx(expected_qty)
    assert rest_rows[0]["realized_pnl"] == pytest.approx(expected_realized)
    assert rest_rows[0]["position_cycle_public_id"] == expected_cycle

    mcp_positions = cast(
        list[JsonObject],
        (await _call_mcp(server, "list_positions", {"wallet_public_id": wallet_id}))["positions"],
    )
    assert len(mcp_positions) == 1
    assert mcp_positions[0]["quantity"] == pytest.approx(expected_qty)
    assert mcp_positions[0]["realized_pnl"] == pytest.approx(expected_realized)
    assert mcp_positions[0]["position_cycle_public_id"] == expected_cycle

    overview_positions = cast(
        list[JsonObject],
        (await _call_mcp(server, "get_wallet_overview", {"wallet_public_id": wallet_id}))[
            "positions"
        ],
    )
    assert len(overview_positions) == 1
    assert overview_positions[0]["quantity"] == pytest.approx(expected_qty)
    assert overview_positions[0]["realized_pnl"] == pytest.approx(expected_realized)


async def test_position_realized_pnl_is_cumulative_across_cycles_and_read_surfaces(
    tmp_path: Path,
) -> None:
    """Coordinator fill path keeps realized_pnl cumulative across cycles on all surfaces.

    Given: a real TraderCoordinator and TradingEngineService processing cycle 1
        (buy 2 at 100 fee 1, sell 2 at 110 fee 1 -> cumulative +18) followed by
        cycle 2 (buy 2 at 100 fee 0.4, partial close 1 at 106 fee 0.2),
    When: each fill runs through TraderCoordinator._handle_execution_fill and
        the resulting SQLite rows are read via repository, REST /api/positions,
        MCP list_positions, and MCP get_wallet_overview,
    Then: the coordinator closes cycle 1 and the projection when flat, opens a
        new position_cycle_public_id on cycle 2 with cumulative realized_pnl
        +17.6, and updates to +23.4 on the partial close across every surface.
    """
    harness = await _build_harness(tmp_path)
    server = _mcp_server(harness)
    wallet = harness.live_wallet_a
    coordinator, engine = _build_coordinator_and_engine(harness, wallet)

    cycle_1 = await _deliver_coordinator_fill(
        harness, coordinator, engine, _FillSpec(wallet, "live", "buy", 2.0, 100.0, 1.0, _T1)
    )
    assert cycle_1 is not None
    await _assert_all_surfaces(harness, server, wallet, (2.0, -1.0, cycle_1))

    flat = await _deliver_coordinator_fill(
        harness, coordinator, engine, _FillSpec(wallet, "live", "sell", 2.0, 110.0, 1.0, _T2)
    )
    assert flat is None
    assert coordinator.trade_service.get_position(engine._shard_key).realized_pnl == pytest.approx(
        18.0
    )
    assert (
        await harness.repo.get_positions(as_of=datetime.now(UTC), wallet_public_ids=[wallet]) == []
    )
    assert await _rest_positions(harness, wallet_id=wallet) == []
    assert (await _call_mcp(server, "list_positions", {"wallet_public_id": wallet}))[
        "positions"
    ] == []
    assert (await _call_mcp(server, "get_wallet_overview", {"wallet_public_id": wallet}))[
        "positions"
    ] == []

    cycle_2 = await _deliver_coordinator_fill(
        harness, coordinator, engine, _FillSpec(wallet, "live", "buy", 2.0, 100.0, 0.4, _T3)
    )
    assert cycle_2 is not None
    assert cycle_2 != cycle_1
    await _assert_all_surfaces(harness, server, wallet, (2.0, 17.6, cycle_2))

    same_cycle = await _deliver_coordinator_fill(
        harness, coordinator, engine, _FillSpec(wallet, "live", "sell", 1.0, 106.0, 0.2, _T4)
    )
    assert same_cycle == cycle_2
    await _assert_all_surfaces(harness, server, wallet, (1.0, 23.4, cycle_2))


async def test_same_wallet_live_and_paper_modes_remain_isolated(
    tmp_path: Path,
) -> None:
    """Live and paper projections for the same instrument and wallet stay isolated.

    Given: one instrument and one wallet carrying distinct open live and paper
        position projections with different realized_pnl totals,
    When: the paper projection is updated and then closed while the live
        projection remains untouched,
    Then: both modes report distinct totals before closure, updating paper
        leaves live unchanged, and closing paper removes only paper while live
        remains intact across repository, REST, and MCP read surfaces.
    """
    harness = await _build_harness(tmp_path)
    server = _mcp_server(harness)
    wallet = harness.live_wallet_a

    live_cycle = await _apply_and_project(
        harness, _FillSpec(wallet, "live", "buy", 2.0, 100.0, 1.0, _T1)
    )
    paper_cycle = await _apply_and_project(
        harness, _FillSpec(wallet, "paper", "buy", 5.0, 100.0, 4.5, _T1)
    )
    assert live_cycle is not None and paper_cycle is not None
    assert live_cycle != paper_cycle

    rows = await harness.repo.get_positions(as_of=datetime.now(UTC), wallet_public_ids=[wallet])
    by_mode = {row["mode"]: row for row in rows}
    assert set(by_mode) == {"live", "paper"}
    assert by_mode["live"]["quantity"] == pytest.approx(2.0)
    assert by_mode["live"]["realized_pnl"] == pytest.approx(-1.0)
    assert by_mode["paper"]["quantity"] == pytest.approx(5.0)
    assert by_mode["paper"]["realized_pnl"] == pytest.approx(-4.5)

    overview_both = cast(
        list[JsonObject],
        (await _call_mcp(server, "get_wallet_overview", {"wallet_public_id": wallet}))["positions"],
    )
    assert len(overview_both) == 2

    updated_paper = await _apply_and_project(
        harness, _FillSpec(wallet, "paper", "sell", 2.0, 105.0, 0.5, _T2)
    )
    assert updated_paper == paper_cycle
    after_update = {
        row["mode"]: row
        for row in await harness.repo.get_positions(
            as_of=datetime.now(UTC), wallet_public_ids=[wallet]
        )
    }
    assert after_update["paper"]["quantity"] == pytest.approx(3.0)
    assert after_update["paper"]["realized_pnl"] == pytest.approx(5.0)
    assert after_update["live"]["quantity"] == pytest.approx(2.0)
    assert after_update["live"]["realized_pnl"] == pytest.approx(-1.0)

    closed_paper = await _apply_and_project(
        harness, _FillSpec(wallet, "paper", "sell", 3.0, 105.0, 0.5, _T3)
    )
    assert closed_paper is None
    await _assert_all_surfaces(harness, server, wallet, (2.0, -1.0, live_cycle))


async def test_position_realized_pnl_scope_respects_as_of_and_wallet_or_mode_isolation(
    tmp_path: Path,
) -> None:
    """Point-in-time as_of reads and separate wallets/modes stay isolated.

    Given: cycle 1 and cycle 2 on live wallet A alongside independent opens
        on live wallet B and a paper wallet for the same instrument,
    When: querying historical as_of timestamps and each wallet independently,
    Then: as_of returns cycle 1 (-1.0), the all-flat gap (empty), cycle 2 open
        (+17.6), and cycle 2 partial close (+23.4), while live wallet B and
        the paper wallet keep their own isolated realized_pnl and cycle IDs.
    """
    harness = await _build_harness(tmp_path)
    server = _mcp_server(harness)
    wallet_a = harness.live_wallet_a

    cycle_1 = await _apply_and_project(
        harness, _FillSpec(wallet_a, "live", "buy", 2.0, 100.0, 1.0, _T1)
    )
    await _apply_and_project(harness, _FillSpec(wallet_a, "live", "sell", 2.0, 110.0, 1.0, _T2))
    cycle_2 = await _apply_and_project(
        harness, _FillSpec(wallet_a, "live", "buy", 2.0, 100.0, 0.4, _T3)
    )
    await _apply_and_project(harness, _FillSpec(wallet_a, "live", "sell", 1.0, 106.0, 0.2, _T4))
    cycle_b = await _apply_and_project(
        harness, _FillSpec(harness.live_wallet_b, "live", "buy", 1.0, 200.0, 0.5, _T5)
    )
    cycle_paper = await _apply_and_project(
        harness, _FillSpec(harness.paper_wallet, "paper", "buy", 3.0, 100.0, 0.3, _T5)
    )
    assert cycle_1 is not None and cycle_2 is not None
    assert cycle_b is not None and cycle_paper is not None
    assert len({cycle_1, cycle_2, cycle_b, cycle_paper}) == 4

    at_cycle_1 = await _rest_positions(
        harness, wallet_id=wallet_a, as_of=_T1 + timedelta(minutes=1)
    )
    assert len(at_cycle_1) == 1
    assert at_cycle_1[0]["position_cycle_public_id"] == cycle_1
    assert at_cycle_1[0]["realized_pnl"] == pytest.approx(-1.0)

    at_flat = await _rest_positions(harness, wallet_id=wallet_a, as_of=_T2 + timedelta(minutes=1))
    assert at_flat == []

    at_cycle_2_open = await _rest_positions(
        harness, wallet_id=wallet_a, as_of=_T3 + timedelta(minutes=1)
    )
    assert len(at_cycle_2_open) == 1
    assert at_cycle_2_open[0]["position_cycle_public_id"] == cycle_2
    assert at_cycle_2_open[0]["realized_pnl"] == pytest.approx(17.6)

    at_cycle_2_partial = await _rest_positions(
        harness, wallet_id=wallet_a, as_of=_T4 + timedelta(minutes=1)
    )
    assert len(at_cycle_2_partial) == 1
    assert at_cycle_2_partial[0]["position_cycle_public_id"] == cycle_2
    assert at_cycle_2_partial[0]["realized_pnl"] == pytest.approx(23.4)

    await _assert_all_surfaces(harness, server, harness.live_wallet_b, (1.0, -0.5, cycle_b))
    await _assert_all_surfaces(harness, server, harness.paper_wallet, (3.0, -0.3, cycle_paper))


async def test_read_surface_documentation_states_cumulative_realized_pnl_scope(
    tmp_path: Path,
) -> None:
    """Schema and MCP tool descriptions disclose cumulative realized_pnl scope.

    Given: PositionData and registered MCP position read tools,
    When: reading PositionData's docstring and the registered MCP tool catalog,
    Then: PositionData, list_positions, and get_wallet_overview all state the
        (instrument, mode, wallet) cumulative scope and unpriced third-currency
        fee exclusion.
    """
    assert PositionData.__doc__ is not None
    schema_doc = " ".join(PositionData.__doc__.lower().split())
    assert "cumulative" in schema_doc
    assert "not scoped to the active" in schema_doc
    assert "(instrument, mode, wallet)" in schema_doc
    assert "unpriced third-currency fees are excluded" in schema_doc

    harness = await _build_harness(tmp_path)
    server = _mcp_server(harness)
    tools = {
        tool.name: " ".join((tool.description or "").lower().split())
        for tool in await server.list_tools()
    }
    assert "cumulative" in tools["list_positions"]
    assert "not scoped to the currently open" in tools["list_positions"]
    assert "(instrument, mode, wallet)" in tools["list_positions"]
    assert "unpriced third-currency fees are excluded" in tools["list_positions"]
    assert "cumulative" in tools["get_wallet_overview"]
    assert "not scoped to the current open cycle" in tools["get_wallet_overview"]
    assert "(instrument, mode, wallet)" in tools["get_wallet_overview"]
    assert "unpriced third-currency fees are excluded" in tools["get_wallet_overview"]
