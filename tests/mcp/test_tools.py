"""tests for MCP tool handlers.

Exercises the two MVP tools exported by
:func:`snapper.mcp.tools.register_mcp_tools`:

    - ``list_instruments`` — read-only, READ_MARKET_DATA permission.
    - ``submit_manual_order`` — write, CREATE_ORDERS permission,
      writes ``TradeCommand`` with ``source_surface="mcp"`` via the
      shared :class:`TradingCapsEnforcer`.

Tests invoke tools directly through MCPServer's tool manager so the
same dispatch path a real MCP client exercises is under test.
"""

import json
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import HTTPException
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy.exc import IntegrityError

from snapper.application.engine.service import compute_shard_key
from snapper.application.plans import cancel_service
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.execution_modifiers import honoured_flags
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.permissions import ROLE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.ids import is_uuid7
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.types import ExecutionMode
from snapper.core.types import OrderExchange
from snapper.data.models import Symbol
from snapper.data.models import Wallet
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentSourceResolution
from snapper.data.repository_types import InstrumentValuationMetadataRow
from snapper.data.repository_types import PortfolioReconciliationReadContextRow
from snapper.data.repository_types import VenueAccountStateRow
from snapper.mcp.server import TOKEN_CLAIMS_CTX
from snapper.mcp.server import get_current_claims
from snapper.mcp.tools import _anticipated
from snapper.mcp.tools import _map_cancel_exception_to_envelope
from snapper.mcp.tools import _parse_iso8601_utc
from snapper.mcp.tools import register_mcp_tools
from tests.helpers.live_admission import live_halt_row
from tests.helpers.live_admission import sell_limit_mark
from tests.mcp.raw_dispatch import call_raw_tool


def _make_claims(
    role: UserRole = UserRole.AI_DELEGATE,
    user_public_id: str = "user-1",
    username: str = "delegate-1",
    operator_public_ids: list[str] | None = None,
    permissions: list[str] | None = None,
) -> TokenClaims:
    """Build a :class:`TokenClaims` for tool-permission tests."""
    now = int(datetime.now(UTC).timestamp())
    resolved_operator_public_ids = (
        operator_public_ids if operator_public_ids is not None else ["op-1"]
    )
    return TokenClaims(
        sub=user_public_id,
        username=username,
        role=role,
        permissions=permissions,
        exp=now + 3600,
        iat=now,
        jti="jti",
        sid="sid",
        user_public_id=user_public_id,
        operator_public_ids=resolved_operator_public_ids,
        primary_operator_public_id=(
            resolved_operator_public_ids[0] if resolved_operator_public_ids else ""
        ),
    )


def _wallet_row(public_id: str, *, is_paper: bool = False) -> dict[str, object]:
    """Build the wallet row shape consumed by the shared resolver."""
    return {"public_id": public_id, "is_paper": is_paper}


def _allow_wallet(repo: Any, wallet_public_id: str = "wallet-1") -> None:
    """Configure a mock repo so ``validate_user_wallet_scope`` admits the wallet.

    The helper sets ``list_accessible_wallets_for_operators`` on the
    AsyncMock to return the single row every ``submit_manual_order``
    test in this module uses. Call before dispatching the tool.
    """
    repo.list_accessible_wallets_for_operators = AsyncMock(
        return_value=[_wallet_row(wallet_public_id)]
    )
    repo.list_active_wallets = AsyncMock(return_value=[_wallet_row(wallet_public_id)])
    repo.list_active_wallet_credentials = AsyncMock(
        return_value=[{"wallet_public_id": wallet_public_id, "exchange": "kraken"}]
    )
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")


def _allow_execution_venue(
    repo: Any,
    wallet_public_id: str,
    *,
    is_paper: bool = False,
    exchange: str = "kraken",
) -> None:
    """Configure active wallet and credential rows for venue validation."""
    repo.list_active_wallets = AsyncMock(
        return_value=[_wallet_row(wallet_public_id, is_paper=is_paper)]
    )
    repo.list_active_wallet_credentials = AsyncMock(
        return_value=[{"wallet_public_id": wallet_public_id, "exchange": exchange}]
    )


def _allow_kraken_btc_paper_source(repo: AsyncMock, paper_public_id: str) -> None:
    """Supply exact source evidence only for an explicitly selected ordinary BTC mirror.

    Args:
        repo: Repository double belonging to an ordinary BTC paper-positive test.
        paper_public_id: Exact paper UUID already used by that test's order request.
    """
    source_public_id = f"{paper_public_id}-kraken-btc"
    resolution: InstrumentSourceResolution = {
        "valuation_public_id": source_public_id,
        "is_paper": True,
        "mapped": True,
    }
    metadata: InstrumentValuationMetadataRow = {
        "exchange": "kraken",
        "base": "BTC",
        "quote": "USD",
        "spec": None,
    }
    source_mappings = {paper_public_id: resolution}
    source_rows = {source_public_id: metadata}
    repo.resolve_source_instrument_public_id = AsyncMock(side_effect=source_mappings.get)
    repo.get_active_instrument_valuation_metadata = AsyncMock(side_effect=source_rows.get)


def _build_server(
    repository: Any = None,
    caps_enforcer: Any = None,
    claims: TokenClaims | None = None,
) -> MCPServer:
    """Construct a MCPServer instance with tools registered + getters wired."""
    server = MCPServer("test")
    register_mcp_tools(
        server,
        repository_getter=lambda: repository,
        caps_enforcer_getter=lambda: caps_enforcer,
        claims_getter=lambda: claims or _make_claims(),
    )
    return server


class _McpCheckOrigError(Exception):
    """Fake PostgreSQL driver error for a CHECK constraint violation."""

    pgcode = "23514"


class _McpPgUniqueOrigError(Exception):
    """Fake PostgreSQL unique violation naming a specific constraint."""

    pgcode = "23505"

    def __init__(self, constraint_name: str) -> None:
        """Store the violated constraint name.

        Args:
            constraint_name: Constraint reported by the driver.
        """
        super().__init__(f'duplicate key value violates unique constraint "{constraint_name}"')
        self.constraint_name = constraint_name


class TestAnticipatedDecorator:
    """The closed rejection vocabulary and the crash-masking opt-in."""

    @pytest.mark.asyncio
    async def test_a_tool_error_passes_through_unwrapped(self) -> None:
        """A ToolError raised inside a tool keeps its identity and text."""

        @_anticipated
        async def failing() -> None:
            """Raise an already-anticipated tool error."""
            raise ToolError("already anticipated")

        with pytest.raises(ToolError, match="already anticipated") as exc:
            await failing()
        assert exc.value.__cause__ is None

    @pytest.mark.asyncio
    async def test_an_unexpected_crash_stays_a_crash(self) -> None:
        """A type outside the closed vocabulary is NOT converted.

        The SDK then masks it as ``Error executing tool <name>``, which is
        the one improvement of mcp 2.1.1 worth keeping: arbitrary crash text
        (tracebacks, SQL, internal hosts) never reaches the client.
        """

        @_anticipated
        async def crashing() -> None:
            """Raise a genuinely unexpected crash type."""
            raise TypeError("internal detail that must stay masked")

        with pytest.raises(TypeError):
            await crashing()


class TestGetCurrentClaims:
    """Coverage for the ContextVar accessor."""

    def test_returns_value_when_set(self) -> None:
        """Given the ContextVar carries a claims, Then it is returned."""
        claims = _make_claims()
        token = TOKEN_CLAIMS_CTX.set(claims)
        try:
            assert get_current_claims() is claims
        finally:
            TOKEN_CLAIMS_CTX.reset(token)

    def test_raises_when_unset(self) -> None:
        """Unset ContextVar → RuntimeError signals middleware misconfiguration."""
        with pytest.raises(RuntimeError, match="misconfigured"):
            get_current_claims()


class TestCancelEnvelopeMapping:
    """Coverage for the cancel-service exception-to-envelope mapper."""

    def test_reraises_unknown_exception(self) -> None:
        """Unknown exceptions are re-raised so real bugs do not get masked."""
        exc = RuntimeError("boom")
        with pytest.raises(RuntimeError, match="boom"):
            _map_cancel_exception_to_envelope(exc, "plan-1")


class TestListInstrumentsTool:
    """Coverage for the ``list_instruments`` MCP tool."""

    @pytest.mark.asyncio
    async def test_returns_sorted_instruments_for_role_with_permission(self) -> None:
        """Valid AI_DELEGATE call → sorted instrument list for the exchange.

        Given: a repository returning three native symbols in an
            unsorted order and a caller with AI_DELEGATE role (which
            includes READ_MARKET_DATA),
        When: the ``list_instruments`` tool is dispatched,
        Then: the result contains ``instruments`` sorted ascending.
        """
        repo = AsyncMock()
        repo.get_exchange_instruments = AsyncMock(return_value=["BTC-USD", "ADA-USD", "ETH-USD"])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_instruments", {"exchange": "kraken"})
        assert result == {
            "exchange": "kraken",
            "instruments": ["ADA-USD", "BTC-USD", "ETH-USD"],
        }
        repo.get_exchange_instruments.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_raises_when_repository_is_none(self) -> None:
        """Pre-lifespan repository → RuntimeError, not an opaque crash.

        Given: the repository getter returns ``None`` (lifespan has
            not initialized the singleton),
        When: the tool is dispatched,
        Then: ToolError bubbles wrapping the underlying RuntimeError —
            MCPServer standardizes tool failures as :class:`ToolError`
            with the original exception chained on ``__cause__``.
        """
        server = _build_server(repository=None)
        with pytest.raises(ToolError) as exc:
            await call_raw_tool(server, "list_instruments", {"exchange": "kraken"})
        assert "Repository not yet initialized" in str(exc.value)

    @pytest.mark.asyncio
    async def test_denied_for_role_without_read_market_data(self) -> None:
        """Role missing READ_MARKET_DATA → PermissionError.

        Given: a contrived role with no permissions,
        When: the tool checks permissions,
        Then: PermissionError is raised with the permission name.
        """
        repo = AsyncMock()
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            with pytest.raises(ToolError) as exc:
                await call_raw_tool(server, "list_instruments", {"exchange": "kraken"})
            assert "read:market_data" in str(exc.value)
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_narrow_token_denies_role_granted_read_permission(self) -> None:
        """Explicit token scope can remove a permission retained by the role.

        Given: An AI delegate role that grants READ_MARKET_DATA but a
            token scoped only to READ_ORDERS,
        When: The raising-path list-instruments tool checks permission,
        Then: MCPServer returns a permission error before repository access.
        """
        repo = AsyncMock()
        claims = _make_claims(permissions=[Permission.READ_ORDERS.value])
        server = _build_server(repository=repo, claims=claims)
        with pytest.raises(ToolError) as exc:
            await call_raw_tool(server, "list_instruments", {"exchange": "kraken"})
        assert Permission.READ_MARKET_DATA.value in str(exc.value)
        repo.get_exchange_instruments.assert_not_awaited()


def _stub_mcp_guard() -> Guard:
    """Build the Guard payload an admitting MCP enforcer stub yields.

    Returns:
        A :class:`Guard` with a placeholder submission and a NULL
        admission notional, matching what the tool body reads.
    """
    return Guard(
        submission=TradeCommandSubmission(
            user_public_id="user-1",
            operator_public_id=None,
            wallet_public_id="wallet-1",
            instrument_public_id=None,
            command_type="create",
            side="buy",
            order_type="market",
            quantity=None,
            price=None,
            source_surface="mcp",
            idempotency_key=None,
        ),
        assigned_public_id="guard-pid",
        submitted_notional_usd=77.25,
    )


def _price_fields_for(order_type: str) -> dict[str, float]:
    """Build the price fields the manual-order rule demands for an order type.

    The rule is asymmetric and rejects the wrong shape before any flag is
    examined, so a modifier test that varied the order type without varying
    these would fail on validation and never reach the gate it is testing.

    Args:
        order_type: One of ``market``, ``limit``, ``stop``, ``stop_limit``.

    Returns:
        The price fields to merge into the tool payload — ``market`` carries
        none, since the field is a limit price under this contract.
    """
    fields: dict[str, float] = {}
    if order_type in {"limit", "stop_limit"}:
        fields["price"] = 50000.0
    if order_type in {"stop", "stop_limit"}:
        fields["stop_price"] = 49000.0
    return fields


class TestSubmitManualOrderTool:
    """Coverage for the ``submit_manual_order`` MCP tool."""

    @pytest.fixture(autouse=True)
    def _no_plan_holds_the_key(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Answer every key lookup of the mocked repository with "no plan holds the key"."""
        monkeypatch.setattr("snapper.mcp.tools.load_stored_key_plan", AsyncMock(return_value=None))

    @pytest.mark.parametrize(
        ("has_caps", "price", "latched", "refusal"),
        [
            (False, 25100.0, False, LIVE_CAPS_ROW_REQUIRED),
            (True, 25100.0, False, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
            (True, 25000.0, False, None),
            (True, 25000.0, True, LIVE_HALT_REDUCTION_UNPROVEN),
        ],
    )
    async def test_live_submit_uses_wallet_and_principal_caps(
        self, has_caps: bool, price: float, latched: bool, refusal: str | None
    ) -> None:
        """Check delegate and wallet caps before creating durable intent.

        Given: A delegate order at or above the cap with varied caps and latch evidence.
        When: The MCP tool receives the submit.
        Then: Only the admitted quantity is written to both intent rows.
        """
        repo = AsyncMock()
        _allow_wallet(repo)
        repo.get_user_trading_caps.return_value = (
            {
                "max_open_orders": 2,
                "max_daily_notional_usd": None,
                "max_order_quantity_per_instrument": None,
            }
            if has_caps
            else None
        )
        repo.session = MagicMock()
        session = repo.session.return_value.__aenter__.return_value
        session.begin_nested = MagicMock()
        rows = [live_halt_row(latched=latched)]
        session.scalars = AsyncMock(return_value=MagicMock(all=MagicMock(return_value=rows)))
        session.execute = AsyncMock(return_value=MagicMock(all=MagicMock(return_value=[])))
        repo.get_active_setting_value.side_effect = lambda key: (LIVE_NOTIONAL_DEFAULTS[key], False)
        repo.get_active_latest_1m_candle_price.return_value = sell_limit_mark()
        repo.get_instrument_spec.return_value = {"lot_size": 0.00000001}
        repo.get_active_instrument_valuation_metadata.return_value = {
            "exchange": "kraken",
            "base": "BTC",
            "quote": "EUR",
            "spec": None,
        }
        repo.resolve_source_instrument_public_id.return_value = {
            "valuation_public_id": "inst-1",
            "is_paper": False,
            "mapped": False,
        }
        repo.count_user_open_commands.return_value = 0
        repo.insert_execution_plan.return_value = (1, "plan-pid")
        repo.insert_trade_command.return_value = (2, "cmd-pid")
        server = _build_server(
            repository=repo, caps_enforcer=TradingCapsEnforcer(repo, USDConverter(repo))
        )
        arguments = {
            "exchange": "kraken",
            "instrument": "BTC-EUR",
            "instrument_public_id": "inst-1",
            "side": "sell",
            "order_type": "limit",
            "quantity": 0.001000009,
            "price": price,
            "wallet_public_id": "wallet-1",
            "idempotency_key": "test-eur-cap",
        }
        if refusal is None:
            result = await call_raw_tool(server, "submit_manual_order", arguments)
            assert result["command_public_id"] == "cmd-pid"
            assert repo.insert_trade_command.await_args.args[0]["quantity"] == 0.001
            assert repo.insert_execution_plan.await_args.args[0]["total_quantity"] == 0.001
            return
        with patch("snapper.mcp.tools.load_stored_key_plan", AsyncMock(return_value=None)):
            answer = _decode_envelope(await call_raw_tool(server, "submit_manual_order", arguments))
        assert (answer["success"], answer["error_code"]) == (False, refusal)
        assert answer["details"]["outcome"] == "refused_before_sending"
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    def _make_enforcer_admit(self) -> MagicMock:
        """Build an enforcer whose ``guard`` is a pass-through async ctx."""

        @asynccontextmanager
        async def _admit(submission: Any) -> Any:
            yield _stub_mcp_guard()

        enforcer = MagicMock()
        enforcer.guard = _admit
        return enforcer

    def _make_enforcer_reject(self) -> MagicMock:
        """Build an enforcer whose ``guard`` raises :class:`CapsViolationError`."""

        class _Ctx:
            async def __aenter__(self) -> None:
                raise CapsViolationError(
                    cap_type="max_open_orders",
                    attempted=6,
                    limit=5,
                    detail="too many open",
                )

            async def __aexit__(self, *_args: Any) -> None:
                """No-op — __aenter__ rejected before the body ran."""

        enforcer = MagicMock()
        enforcer.guard = MagicMock(return_value=_Ctx())
        return enforcer

    @pytest.mark.asyncio
    @pytest.mark.parametrize("idempotency_key", ["idem-1", "x" * 64])
    async def test_happy_path_writes_trade_command_with_mcp_source_surface(
        self, idempotency_key: str
    ) -> None:
        """Valid call → both plan + command inserted with source_surface='mcp'.

        Given: caller holds CREATE_ORDERS (AI_DELEGATE), a cap-admit
            enforcer, and a repo returning synthetic UUID7s,
        When: ``submit_manual_order`` is dispatched,
        Then: the returned payload carries the plan + command UUIDs
            AND the command insert received ``source_surface="mcp"``.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "wallet_public_id": "wallet-1",
                "idempotency_key": idempotency_key,
                "price": 50000.0,
            },
        )
        assert result["plan_public_id"] == "plan-pid"
        assert result["command_public_id"] == "cmd-pid"
        assert result["source_surface"] == "mcp"
        scope_args = repo.list_accessible_wallets_for_operators.call_args.args
        assert scope_args[0] == ["op-1"]
        expected_shard_key = compute_shard_key(
            instrument="BTC-USD",
            exchange=cast(OrderExchange, "kraken"),
            mode=cast(ExecutionMode, "live"),
            wallet_public_id="wallet-1",
            strategy_tag=None,
        )
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert expected_shard_key != "kraken.BTC-USD.live"
        assert plan_row["mode"] == "live"
        assert cmd_row["mode"] == "live"
        assert plan_row["shard_key"] == expected_shard_key
        assert cmd_row["shard_key"] == expected_shard_key
        assert cmd_row["source_surface"] == "mcp"
        assert plan_row["idempotency_key"] == idempotency_key
        assert cmd_row["submitted_notional_usd"] == 77.25
        assert cmd_row["ai_review_public_id"] is None

    @pytest.mark.asyncio
    async def test_paper_exchange_writes_paper_mode_rows_and_shard(self) -> None:
        """Persist ordinary Spot paper scope after authoritative source admission.

        Given: A BTC paper UUID mapped to an exact positively classified Kraken source.
        When: The registered MCP tool submits an ordinary cash limit order.
        Then: Plan and command preserve paper scope after the source profile is verified.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-paper"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-paper"))
        _allow_wallet(repo, "paper-wallet")
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("paper-wallet", is_paper=True)]
        )
        repo.list_active_wallets = AsyncMock(
            return_value=[_wallet_row("paper-wallet", is_paper=True)]
        )
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[{"wallet_public_id": "paper-wallet", "exchange": "paper"}]
        )
        repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="paper-inst")
        _allow_kraken_btc_paper_source(repo, "paper-inst")
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "paper",
                "instrument": "BTC-USD",
                "instrument_public_id": "paper-inst",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "wallet_public_id": "paper-wallet",
                "idempotency_key": "idem-paper",
                "price": 50000.0,
            },
        )
        assert result["command_public_id"] == "cmd-paper"
        plan_row = repo.insert_execution_plan.await_args.args[0]
        command_row = repo.insert_trade_command.await_args.args[0]
        assert plan_row["exchange"] == "paper"
        assert plan_row["mode"] == "paper"
        assert plan_row["shard_key"] == "paper.BTC-USD.paper.wpaperwallet"
        assert command_row["exchange"] == "paper"
        assert command_row["mode"] == "paper"
        assert command_row["shard_key"] == "paper.BTC-USD.paper.wpaperwallet"
        repo.resolve_source_instrument_public_id.assert_awaited_once_with("paper-inst")
        repo.get_active_instrument_valuation_metadata.assert_awaited_once_with(
            "paper-inst-kraken-btc"
        )

    @pytest.mark.asyncio
    async def test_explicit_paper_wallet_on_live_venue_is_refused_before_writes(self) -> None:
        """An explicit paper wallet cannot bypass live-mode wallet parity."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo, "paper-wallet")
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("paper-wallet", is_paper=True)]
        )
        repo.list_active_wallets = AsyncMock(
            return_value=[_wallet_row("paper-wallet", is_paper=True)]
        )
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "wallet_public_id": "paper-wallet",
                "idempotency_key": "idem-paper-live",
                "price": 50000.0,
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "mode_wallet_mismatch"
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_missing_execution_credential_is_refused_before_writes(self) -> None:
        """A wallet without a venue executor credential fails closed."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        repo.list_active_wallet_credentials = AsyncMock(return_value=[])
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-no-credential",
                "price": 50000.0,
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "wallet_credential_missing"
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_provenance_rows_carry_uuid7_session_id(self) -> None:
        """Plan and command rows stamp a canonical UUID7 session_id.

        Regression for the 2026-07-10 prod incident: the MCP path used
        to write the literal sequence-stream NAME ('rest.mcp') into the
        UUID-typed ``session_id`` columns — Postgres rejected the
        insert with an asyncpg DataError while SQLite-backed tests were
        blind to the type violation. This pin validates UUID7-ness
        directly so no dialect can mask it again.

        Given: a valid manual-order call against mocked persistence,
        When: ``submit_manual_order`` is dispatched,
        Then: BOTH the execution-plan row and the trade-command row
            carry a canonical UUID7 ``session_id`` (identical across
            the two rows — one tracker session) and their sequence_ids
            advance monotonically within the manual-order stream.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-uuid7-pin",
                "price": 50000.0,
            },
        )
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert is_uuid7(plan_row["session_id"])
        assert is_uuid7(cmd_row["session_id"])
        assert plan_row["session_id"] == cmd_row["session_id"]
        assert cmd_row["sequence_id"] == plan_row["sequence_id"] + 1

    @pytest.mark.asyncio
    async def test_spoofed_instrument_public_id_is_rejected(self) -> None:
        """A caller-cited PID mismatching the symbol/exchange rejects.

        Given: a BTC-USD/kraken order citing an UNRELATED instrument's
            public id (a delegate trying to price caps against a
            cheaper identity),
        When: ``submit_manual_order`` runs,
        Then: the tool rejects with ``instrument_identity_mismatch``
            and neither the plan nor the command inserts.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-real-btc")
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-cheap-shitcoin",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-spoof",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "instrument_identity_mismatch"
        assert envelope["details"]["resolved_instrument_public_id"] == "inst-real-btc"
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unknown_instrument_identity_is_rejected(self) -> None:
        """A (symbol, exchange) pair with no active instrument rejects.

        Given: a submission whose (instrument, exchange) resolves to no
            active instrument row,
        When: ``submit_manual_order`` runs,
        Then: the tool rejects with ``instrument_identity_mismatch``.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "GHOST-USD",
                "instrument_public_id": "inst-ghost",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-ghost",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "instrument_identity_mismatch"
        assert envelope["details"]["resolved_instrument_public_id"] is None
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_omitted_wallet_resolves_single_live_wallet(self) -> None:
        """Omitted wallet resolves to the caller's single accessible live wallet."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        _allow_execution_venue(repo, "wallet-live")
        repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "idempotency_key": "idem-auto-one",
            },
        )
        assert result["plan_public_id"] == "plan-pid"
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert plan_row["wallet_public_id"] == "wallet-live"
        assert cmd_row["wallet_public_id"] == "wallet-live"
        assert repo.list_accessible_wallets_for_operators.await_count == 2

    @pytest.mark.asyncio
    async def test_omitted_wallet_with_multiple_live_wallets_returns_structured_ambiguity(
        self,
    ) -> None:
        """Multiple live wallet candidates return ``wallet_ambiguous``."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-a"), _wallet_row("wallet-b")]
        )
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "idempotency_key": "idem-auto-many",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "wallet_ambiguous"
        assert envelope["details"]["candidate_wallet_public_ids"] == [
            "wallet-a",
            "wallet-b",
        ]
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_omitted_wallet_with_no_live_wallets_returns_structured_unresolved(
        self,
    ) -> None:
        """Zero wallet candidates return ``wallet_unresolved``."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(return_value=[])
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "idempotency_key": "idem-auto-zero",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "wallet_unresolved"
        assert envelope["details"]["candidate_wallet_public_ids"] == []
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_omitted_live_wallet_with_only_paper_wallet_returns_unresolved(
        self,
    ) -> None:
        """A live MCP order never binds the caller's single paper wallet."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-paper", is_paper=True)]
        )
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "idempotency_key": "idem-auto-paper",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "wallet_unresolved"
        assert envelope["details"]["candidate_wallet_public_ids"] == []
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_omitted_live_wallet_without_operator_context_returns_unresolved(
        self,
    ) -> None:
        """Live MCP autolookup fails closed without operator claims."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock()
        claims = _make_claims(operator_public_ids=[])
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
            claims=claims,
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "idempotency_key": "idem-auto-no-operator",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "wallet_unresolved"
        repo.list_accessible_wallets_for_operators.assert_not_called()
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("wallet_public_id", "wallets"),
        [
            ("", [_wallet_row("wallet-live")]),
            ("   ", [_wallet_row("wallet-a"), _wallet_row("wallet-b")]),
        ],
    )
    async def test_blank_wallet_returns_invalid_argument_without_autolookup(
        self,
        wallet_public_id: str,
        wallets: list[dict[str, object]],
    ) -> None:
        """Blank MCP wallet IDs are invalid explicit values.

        Given: a blank explicit wallet ID and one or many accessible wallets,
        When: ``submit_manual_order`` prepares the manual order,
        Then: it returns a structured invalid-argument envelope without
            resolving or writing against any wallet.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(return_value=wallets)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "wallet_public_id": wallet_public_id,
                "idempotency_key": "idem-blank-wallet",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        assert envelope["message"] == "wallet_public_id must not be blank."
        assert envelope["details"]["field"] == "wallet_public_id"
        repo.list_accessible_wallets_for_operators.assert_not_called()
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_explicit_wallet_with_multiple_accessible_wallets_is_unchanged(
        self,
    ) -> None:
        """Explicit wallet bypasses autolookup and keeps scope validation."""
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-1"), _wallet_row("wallet-2")]
        )
        _allow_execution_venue(repo, "wallet-1")
        repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-explicit-many",
            },
        )
        assert result["command_public_id"] == "cmd-pid"
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert plan_row["wallet_public_id"] == "wallet-1"
        assert cmd_row["wallet_public_id"] == "wallet-1"
        assert repo.list_accessible_wallets_for_operators.await_count == 1

    @pytest.mark.asyncio
    async def test_stop_order_without_trigger_is_rejected_before_any_write(self) -> None:
        """A stop order missing stop_price fails validation pre-persist (#156).

        Given: a stop submit with no stop_price,
        When: ``submit_manual_order`` runs,
        Then: the manual-order evaluator rule rejects it (same rule as
            REST 422) and neither the plan nor the command is written —
            MCP can no longer produce half-formed stop commands.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        with pytest.raises(ToolError, match="requires stop_price"):
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "sell",
                    "order_type": "stop",
                    "quantity": 0.5,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-stop-1",
                },
            )
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_stop_order_with_trigger_persists_core_type_and_stop_price(self) -> None:
        """A valid stop_limit submit persists the trigger durably (#156).

        Given: a stop_limit submit with price and stop_price,
        When: ``submit_manual_order`` runs,
        Then: the command row stores CORE order_type with stop_price,
            and the plan params carry stop_price WITHOUT the legacy
            venue_order_type key.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "sell",
                "order_type": "stop_limit",
                "quantity": 0.5,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-stop-2",
                "price": 47900.0,
                "stop_price": 48000.0,
            },
        )
        assert result["command_public_id"] == "cmd-pid"
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert cmd_row["order_type"] == "stop_limit"
        assert cmd_row["price"] == 47900.0
        assert cmd_row["stop_price"] == 48000.0
        plan_row = repo.insert_execution_plan.await_args.args[0]
        assert plan_row["params"]["stop_price"] == 48000.0
        assert "venue_order_type" not in plan_row["params"]

    async def _dispatch_manual_order_with_modifiers(
        self,
        modifiers: dict[str, object],
        exchange: str = "kraken",
        paper_wallet: bool = False,
        order_type: str = "limit",
    ) -> tuple[AsyncMock, dict[str, Any]]:
        """Dispatch a baseline limit submit plus optional execution modifiers.

        Keeps the modifier tests focused on persisted destinations by
        holding every other tool argument fixed across them. The paper case
        explicitly binds the baseline BTC mirror to its known Kraken cash source.

        Args:
            modifiers: Extra tool arguments merged over the baseline
                payload — the optional ``leverage`` / ``post_only`` /
                ``reduce_only`` parameters under test.
            exchange: Venue to submit against. Overridden by the flag
                tests, because which modifiers survive is a property of
                the venue's client rather than of the request.
            order_type: Order type to submit. Overridden by the
                ``post_only`` tests, because maker-only reaches the wire
                only on the resting types and the two Kraken venues
                disagree on which those are.
            paper_wallet: Make the scoped wallet a paper wallet. Required
                whenever ``exchange="paper"``, because the tool derives
                mode from the venue and then requires mode and wallet to
                agree — a live wallet on the paper venue is refused as
                ``mode_wallet_mismatch`` long before any flag is examined.

        Returns:
            The repository mock — whose ``insert_execution_plan`` and
            ``insert_trade_command`` await args carry the rows the caller
            asserts on — paired with the tool's response envelope, so a
            caller can assert on a refusal instead of on persistence.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        _allow_wallet(repo)
        _allow_execution_venue(repo, "wallet-1", exchange=exchange, is_paper=paper_wallet)
        if exchange == "paper":
            _allow_kraken_btc_paper_source(repo, "inst-1")
        repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        result = await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": exchange,
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": order_type,
                "quantity": 0.5,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-modifier",
                **_price_fields_for(order_type),
                **modifiers,
            },
        )
        return repo, result

    @pytest.mark.asyncio
    async def test_omitted_execution_modifiers_write_the_pre_parity_row_shape(self) -> None:
        """Omitting all three modifiers persists exactly what the tool wrote before.

        Given: a submit passing none of ``leverage``, ``post_only`` or
            ``reduce_only``,
        When: ``submit_manual_order`` runs,
        Then: the plan params carry exactly the key set they carried
            before the modifiers existed, plus the request digest that
            tells a retry from another order, and the command row still
            holds ``leverage=None`` / ``reduce_only=False``. This is
            the compatibility proof: every MCP client that never
            learns about the new parameters keeps producing identical
            rows.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers({})
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert set(plan_row["params"]) == {
            "order_type",
            "side",
            "child_client_order_id",
            "native_instrument",
            "price",
            "request_digest",
        }
        assert cmd_row["leverage"] is None
        assert cmd_row["reduce_only"] is False

    @pytest.mark.asyncio
    async def test_leverage_reaches_plan_params_and_command_column(self) -> None:
        """Leverage lands in both REST destinations and nowhere else.

        Given: a submit carrying ``leverage=5``,
        When: ``submit_manual_order`` runs,
        Then: the plan params gain a ``leverage`` key and the command
            row's ``leverage`` column holds the same value, matching
            the REST create-order route which writes both.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers({"leverage": 5})
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert plan_row["params"]["leverage"] == 5
        assert cmd_row["leverage"] == 5
        assert cmd_row["reduce_only"] is False
        assert "post_only" not in plan_row["params"]

    @pytest.mark.asyncio
    async def test_post_only_reaches_the_command_row_and_the_plan(self) -> None:
        """Post-only must reach the DURABLE row, or the venue never sees it.

        Given: a submit carrying ``post_only=True``,
        When: ``submit_manual_order`` runs,
        Then: the flag lands on BOTH the plan params and the command row.

        The command row is the load-bearing half. An earlier version of this
        test asserted the opposite — that ``post_only`` reaches plan params
        ONLY — and in doing so pinned a real defect: the executor builds its
        venue request from the command row, so a flag that stopped at the plan
        was inert. A caller asking for maker-only placement got an order that
        could take liquidity and pay taker fees, which is the precise outcome
        the flag exists to prevent. Migration 0051 gave it a column beside
        ``leverage`` and ``reduce_only``, which already travelled that path.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers({"post_only": True})
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert plan_row["params"]["post_only"] is True
        assert cmd_row["post_only"] is True
        assert cmd_row["leverage"] is None
        assert cmd_row["reduce_only"] is False

    @pytest.mark.asyncio
    async def test_post_only_left_false_is_omitted_from_plan_params(self) -> None:
        """An explicit false post-only is stored the same way as an omitted one.

        Given: a submit passing ``post_only=False`` explicitly,
        When: ``submit_manual_order`` runs,
        Then: no ``post_only`` key is written, because the omission
            rule keys off the value rather than off argument presence
            and an absent key means exactly what a stored ``false``
            would mean to every reader.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers({"post_only": False})
        plan_row = repo.insert_execution_plan.await_args.args[0]
        assert "post_only" not in plan_row["params"]

    @pytest.mark.asyncio
    async def test_reduce_only_reaches_command_column_only(self) -> None:
        """Reduce-only follows REST into the command column, not the plan params.

        Given: a Kraken spot margin submit carrying ``reduce_only=True``
            and ``leverage=2``,
        When: ``submit_manual_order`` runs,
        Then: the command row's ``reduce_only`` column is set while
            the plan params stay free of the key. The ``manual_once``
            docstring lists ``reduce_only`` as an accepted plan param,
            but REST never writes it there and this tool mirrors the
            route rather than the docstring.

        Kraken spot forwards the clamp for margin orders. Futures CREATE
        remains behind its accounting admission barrier, so it cannot serve
        as the positive persistence fixture for this independent modifier rule.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": True, "leverage": 2}, exchange="kraken"
        )
        assert result["command_public_id"] == "cmd-pid"
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert cmd_row["reduce_only"] is True
        assert "reduce_only" not in plan_row["params"]
        assert cmd_row["leverage"] == 2

    @pytest.mark.asyncio
    async def test_reduce_only_is_refused_where_snapper_does_not_send_it(self) -> None:
        """A venue whose client drops the flag refuses instead of submitting unclamped.

        Given: a submit carrying ``reduce_only=True`` against ``walutomat``,
        When: ``submit_manual_order`` runs,
        Then: it fails with ``order_flags_unsupported`` and writes neither a
            plan nor a command.

        This test used to assert the refusal on ``kraken``, and that was
        WRONG about the exchange. Kraken spot's API accepts reduce-only —
        ``kraken.spot`` exposes it on ``create_order`` — so the old refusal
        told the caller the venue could not do something it does. Only our
        client failed to send it, which is now fixed. The refusal survives
        only where it is true: Walutomat and Kraken equities reference none
        of these flags.

        Note the wording the envelope must carry. It says SNAPPER does not
        send the flag, never that the exchange lacks the feature, because a
        caller acting on the latter would go looking for a different venue
        when the real remedy is a different client.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": True}, exchange="walutomat"
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "order_flags_unsupported"
        assert envelope["details"]["flags"] == ["reduce_only"]
        assert envelope["details"]["supported_exchanges"]["reduce_only"] == [
            "kraken",
            "kraken_futures",
        ]
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_bare_reduce_only_preserves_futures_capability_refusal(self) -> None:
        """A valid Futures modifier cannot enable a market-data-only instrument.

        Given: a submit carrying ``reduce_only=True`` and no leverage against
            ``kraken_futures``,
        When: ``submit_manual_order`` runs,
        Then: The instrument's market-data-only capability refusal is returned before any
            plan or command is persisted, without applying the spot margin rule.

        The venue adapter supports bare reduce-only. That modifier capability
        does not grant catalog execution capability. This request is refused at
        the earlier capability boundary before product accounting admission.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": True}, exchange="kraken_futures"
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "instrument_market_data_only"
        assert envelope["details"] == {
            "symbol": "BTC-USD",
            "exchange": "kraken_futures",
            "reason": (
                "SymbolExchangeCapability.can_trade is False for this "
                "(symbol, exchange); use an execution-capable instrument"
            ),
        }
        repo.insert_execution_plan.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_spot_reduce_only_without_leverage_is_refused(self) -> None:
        """Cash spot has no margin position for the clamp to bind to.

        Given: a submit carrying ``reduce_only=True`` and no leverage against
            ``kraken``,
        When: ``submit_manual_order`` runs,
        Then: it fails with ``reduce_only_requires_margin``.

        The venue attaches reduce-only to a leveraged position; a cash order
        has none. The rule is enforced HERE and deliberately not in the
        exchange client, because the client serves every producer of the flag,
        not just this tool. The strategy engine's closing order, the paired
        execution guard scanner's protective flatten, and the bracket and
        trailing-stop exits all emit ``reduce_only`` with no leverage. A
        client-side version of this rule would refuse every one of them,
        leaving spot positions that can be opened and never closed.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": True}, exchange="kraken"
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "reduce_only_requires_margin"
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_leveraged_spot_reduce_only_is_accepted(self) -> None:
        """With margin on, spot takes the clamp and it reaches the command row.

        Given: a submit carrying ``reduce_only=True`` and ``leverage=2``
            against ``kraken``,
        When: ``submit_manual_order`` runs,
        Then: the order is accepted and both modifiers reach the command row.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": True, "leverage": 2}, exchange="kraken"
        )
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert cmd_row["reduce_only"] is True
        assert cmd_row["leverage"] == 2

    @pytest.mark.asyncio
    async def test_leverage_on_futures_is_refused_without_calling_it_unsupported(
        self,
    ) -> None:
        """Futures trade on leverage; it is simply not an order parameter there.

        Given: a submit carrying ``leverage=2`` against ``kraken_futures``,
        When: ``submit_manual_order`` runs,
        Then: it fails with ``leverage_not_an_order_parameter`` and the message
            does NOT claim the venue lacks leverage.

        The distinction is the whole point of the refusal. ``sendorder`` has no
        leverage field — leverage there is a per-symbol account preference set
        through a separate call and outliving the order. A message saying the
        venue does not support leverage would be false, and would send an
        autonomous caller hunting for another venue when the position it wants
        is perfectly available on this one.

        Snapper does not set that preference on the caller's behalf, because it
        is account-wide for the symbol and persists: one manual order would
        silently re-lever every other position on it.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"leverage": 2}, exchange="kraken_futures"
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "leverage_not_an_order_parameter"
        assert "does not support" not in envelope["message"]
        assert "trades on leverage" in envelope["message"]
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_paper_accepts_reduce_only_and_discloses_that_it_is_inert(self) -> None:
        """Disclose inert reduce-only for an explicitly proven ordinary cash paper profile.

        Given: A known BTC paper mirror and a submit carrying reduce_only=True.
        When: submit_manual_order checks its authoritative Kraken cash source.
        Then: It persists the paper order and names reduce_only in inert_flags.

        This disclosure describes cash-only rehearsal. Derivative and token
        source-profile barriers remain independent and are not bypassed by the flag.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": True}, exchange="paper", paper_wallet=True
        )
        assert result["inert_flags"] == ["reduce_only"]
        repo.insert_execution_plan.assert_awaited()
        assert repo.insert_trade_command.await_args.args[0]["reduce_only"] is True
        repo.resolve_source_instrument_public_id.assert_awaited_once_with("inst-1")
        repo.get_active_instrument_valuation_metadata.assert_awaited_once_with("inst-1-kraken-btc")

    @pytest.mark.asyncio
    async def test_post_only_is_not_disclosed_as_inert_where_the_venue_honours_it(
        self,
    ) -> None:
        """Kraken forwards post-only now, so disclosing it as inert would lie.

        Given: a submit carrying ``post_only=True`` against ``kraken``,
        When: ``submit_manual_order`` runs,
        Then: ``inert_flags`` is empty.

        This assertion is the inverse of the one it replaces, and the inversion
        is the point. ``post_only`` genuinely WAS inert everywhere: it reached
        the execution plan's JSON params while the executor builds its venue
        request from the command row, so nothing downstream could act on it.
        Migration 0051 carried it through, and Kraken spot has always been able
        to send it (``postOnly`` over ccxt, ``oflags=post`` natively).

        A stale "inert" disclosure is the more dangerous direction of the two:
        a caller told the constraint was ignored may place a second order to
        compensate for protection the first one actually had.
        """
        _, result = await self._dispatch_manual_order_with_modifiers({"post_only": True})
        assert result["inert_flags"] == []

    @pytest.mark.asyncio
    async def test_post_only_is_refused_where_it_is_dropped(self) -> None:
        """A venue that never reads the flag refuses rather than accepting quietly.

        Given: a submit carrying ``post_only=True`` against ``walutomat``,
        When: ``submit_manual_order`` runs,
        Then: it fails with ``order_flags_unsupported``.

        This replaces an assertion that the flag was merely DISCLOSED here.
        Disclosure was the right answer while nothing anywhere honoured the
        flag; once it genuinely reaches Kraken, a venue that drops it is
        submitting an order without protection the caller asked for, and that
        is a refusal.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"post_only": True}, exchange="walutomat"
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "order_flags_unsupported"
        assert envelope["details"]["flags"] == ["post_only"]
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_post_only_is_refused_on_a_taker_order_type(self) -> None:
        """Maker-only cannot apply to an order that must take liquidity.

        Given: a submit carrying ``post_only=True`` with ``order_type='market'``
            against ``kraken``,
        When: ``submit_manual_order`` runs,
        Then: it fails with ``post_only_order_type_unsupported``.

        The venue set alone is too coarse a gate here. Kraken spot honours
        post-only, so the venue check passes, and the flag would then be
        persisted on an order that cannot rest on the book.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"post_only": True}, exchange="kraken", order_type="market"
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "post_only_order_type_unsupported"
        assert envelope["details"]["supported_order_types"] == ["limit", "stop_limit"]
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_post_only_on_a_spot_stop_limit_is_accepted(self) -> None:
        """Spot stop-limit rests on the book, so the flag survives to the wire.

        Given: a submit carrying ``post_only=True`` with
            ``order_type='stop_limit'`` against ``kraken``,
        When: ``submit_manual_order`` runs,
        Then: the order is accepted.

        Worth pinning because it is the case a coarser rule gets wrong. A
        stop-limit reaches ccxt as type ``limit`` and comes out with
        ``oflags=post`` on the wire, so refusing it — and telling the caller
        the transport would have rejected it — would both block working
        behaviour and misstate what the transport does.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers(
            {"post_only": True}, exchange="kraken", order_type="stop_limit"
        )
        assert repo.insert_trade_command.await_args.args[0]["post_only"] is True

    @pytest.mark.asyncio
    async def test_post_only_on_a_futures_stop_limit_is_refused(self) -> None:
        """Futures rewrite only the plain limit type, so the flag vanishes here.

        Given: a submit carrying ``post_only=True`` with
            ``order_type='stop_limit'`` against ``kraken_futures``,
        When: ``submit_manual_order`` runs,
        Then: it fails with ``post_only_order_type_unsupported``.

        The two venues differ on exactly this input, which is why the gate is
        keyed on the pair and not on the order type alone. Futures carry
        post-only by rewriting the order type ``lmt`` to ``post``; a stop-limit
        maps to ``stp`` and the flag is dropped with no error at all.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"post_only": True}, exchange="kraken_futures", order_type="stop_limit"
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "post_only_order_type_unsupported"
        assert envelope["details"]["supported_order_types"] == ["limit"]
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_unenumerated_venue_honours_nothing(self) -> None:
        """The capability table fails closed for a venue nobody listed.

        Given: a venue absent from the honoured-flag table,
        When: the honoured set is read,
        Then: it is empty.

        Pinned as a property rather than a convention, because the hazard is a
        venue added later inheriting permission to accept a flag its client
        drops. The default must make silence mean "sends nothing".
        """
        assert honoured_flags("some_venue_added_next_year") == frozenset()

    @pytest.mark.asyncio
    async def test_an_order_whose_flags_are_all_honoured_discloses_nothing(self) -> None:
        """The disclosure stays empty when every requested flag is acted on.

        Given: a submit with no inert modifiers,
        When: ``submit_manual_order`` runs,
        Then: ``inert_flags`` is present and empty.

        Present rather than absent so a caller can read the key
        unconditionally, and empty rather than omitted so "no disclosure"
        is distinguishable from "an older server that never disclosed".
        """
        _, result = await self._dispatch_manual_order_with_modifiers({"leverage": 3})
        assert result["inert_flags"] == []

    @pytest.mark.asyncio
    async def test_reduce_only_omitted_is_unaffected_by_the_venue_guard(self) -> None:
        """The guard keys off the flag, never off the venue alone.

        Given: a submit against ``kraken`` passing no ``reduce_only``,
        When: ``submit_manual_order`` runs,
        Then: it succeeds — the refusal must not become a blanket ban
            on spot orders, which is the obvious way to break every
            existing caller while fixing the unclamped-order hazard.
        """
        repo, result = await self._dispatch_manual_order_with_modifiers(
            {"reduce_only": False}, exchange="kraken"
        )
        assert result["command_public_id"] == "cmd-pid"
        repo.insert_trade_command.assert_awaited()

    @pytest.mark.asyncio
    async def test_leverage_is_not_gated_by_instrument_capabilities(self) -> None:
        """Leverage passes through unvalidated, exactly as it does over REST.

        Given: a submit carrying an implausibly large ``leverage``,
        When: ``submit_manual_order`` runs,
        Then: the value persists untouched and the instrument
            capability read is never awaited. The REST create-order
            route consults neither ``supports_leverage`` nor
            ``max_leverage_*`` for manual orders, so this tool must
            not invent a gate that would make one surface silently
            stricter than the other. This test pins that deliberate
            choice: if a leverage gate is ever wanted it belongs on
            both surfaces at once, and this assertion should fail
            loudly when that happens.
        """
        repo, _ = await self._dispatch_manual_order_with_modifiers({"leverage": 500})
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert plan_row["params"]["leverage"] == 500
        assert cmd_row["leverage"] == 500
        repo.get_instrument_capabilities.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_caps_violation_propagates(self) -> None:
        """Enforcer rejection → the caps refusal envelope reaches the MCP client.

        Given: the caps guard raises on entry and no plan holds the key,
        When: ``submit_manual_order`` runs,
        Then: the envelope names the cap, says the key is still free, and
            the repository insert is NEVER invoked — mirroring REST 422.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_reject(),
        )
        with patch("snapper.mcp.tools.load_stored_key_plan", AsyncMock(return_value=None)):
            answer = _decode_envelope(
                await call_raw_tool(
                    server,
                    "submit_manual_order",
                    {
                        "exchange": "kraken",
                        "instrument": "BTC-USD",
                        "instrument_public_id": "inst-1",
                        "side": "buy",
                        "order_type": "market",
                        "quantity": 1.0,
                        "wallet_public_id": "wallet-1",
                        "idempotency_key": "idem-x",
                    },
                )
            )
        assert (answer["success"], answer["error_code"]) == (False, "max_open_orders")
        assert answer["details"]["new_idempotency_key_required"] is False
        repo.insert_execution_plan.assert_not_called()
        repo.insert_trade_command.assert_not_called()

    @pytest.mark.asyncio
    async def test_denied_for_role_without_create_orders(self) -> None:
        """Caller missing CREATE_ORDERS → ``permission_denied`` envelope, no DB touch."""
        repo = AsyncMock()
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        try:
            server = MCPServer("test")
            register_mcp_tools(
                server,
                repository_getter=lambda: repo,
                caps_enforcer_getter=lambda: None,
                claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
            )
            answer = _decode_envelope(
                await call_raw_tool(
                    server,
                    "submit_manual_order",
                    {
                        "exchange": "kraken",
                        "instrument": "BTC-USD",
                        "instrument_public_id": "inst-1",
                        "side": "buy",
                        "order_type": "market",
                        "quantity": 1.0,
                        "wallet_public_id": "wallet-1",
                        "idempotency_key": "idem-y",
                    },
                )
            )
            assert (answer["success"], answer["error_code"]) == (False, "permission_denied")
            assert "create:orders" in answer["message"]
            assert repo.mock_calls == []
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_raises_when_repository_or_enforcer_none(self) -> None:
        """Pre-lifespan repo / enforcer → RuntimeError.

        Given: neither the repository nor the caps enforcer is
            initialized yet,
        When: the write tool is dispatched,
        Then: RuntimeError is raised with the lifespan-startup message.
        """
        server = _build_server(repository=None, caps_enforcer=None)
        with pytest.raises(ToolError) as exc:
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-z",
                },
            )
        assert "lifespan startup" in str(exc.value)

    @pytest.mark.asyncio
    async def test_idempotency_conflict_postgres_sqlstate_maps_to_key_reused(self) -> None:
        """PostgreSQL unique-violation SQLSTATE 23505 → ``idempotency_key_reused``.

        Given: ``insert_execution_plan`` raises :class:`IntegrityError`
            whose driver-level ``orig`` exception carries
            ``pgcode='23505'`` (PostgreSQL standard SQLSTATE for
            unique-constraint violation),
        When: the write tool runs,
        Then: the client gets the ``idempotency_key_reused`` envelope
            because the plan holding the key can't be read, and no
            command is written. Detection
            uses structured inspection of ``orig.pgcode`` and the
            violated ``constraint_name``, NOT
            substring matching — a reformatted message from a psycopg
            version bump won't silently break this.
        """

        class _PgOrigError(Exception):
            pgcode = "23505"
            constraint_name = "uq_ep_idempotency_key"

        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(
            side_effect=IntegrityError("INSERT failed", params=None, orig=_PgOrigError())
        )
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        with patch("snapper.mcp.tools.load_stored_key_plan", AsyncMock(return_value=None)):
            answer = _decode_envelope(
                await call_raw_tool(
                    server,
                    "submit_manual_order",
                    {
                        "exchange": "kraken",
                        "instrument": "BTC-USD",
                        "instrument_public_id": "inst-1",
                        "side": "buy",
                        "order_type": "market",
                        "quantity": 1.0,
                        "wallet_public_id": "wallet-1",
                        "idempotency_key": "idem-dup-pg",
                    },
                )
            )
        assert (answer["success"], answer["error_code"]) == (False, "idempotency_key_reused")
        assert answer["details"] == {
            "outcome": "unknown",
            "payload_matches": None,
            "send_again": False,
        }
        repo.insert_trade_command.assert_not_called()

    @pytest.mark.asyncio
    async def test_idempotency_conflict_sqlite_extcode_maps_to_key_reused(self) -> None:
        """SQLite extended result code 2067 → ``idempotency_key_reused``.

        Given: ``insert_execution_plan`` raises :class:`IntegrityError`
            whose driver ``orig`` exception carries
            ``sqlite_errorcode=2067``
            (``SQLITE_CONSTRAINT_UNIQUE``),
        When: the write tool runs,
        Then: the client-visible conflict detail — parallel path to
            the PostgreSQL test using the SQLite-native code.
        """

        class _SqliteOrigError(Exception):
            sqlite_errorcode = 2067

        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(
            side_effect=IntegrityError(
                "INSERT failed",
                params=None,
                orig=_SqliteOrigError("UNIQUE constraint failed: execution_plans.idempotency_key"),
            )
        )
        repo.insert_trade_command = AsyncMock()
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        with patch("snapper.mcp.tools.load_stored_key_plan", AsyncMock(return_value=None)):
            answer = _decode_envelope(
                await call_raw_tool(
                    server,
                    "submit_manual_order",
                    {
                        "exchange": "kraken",
                        "instrument": "BTC-USD",
                        "instrument_public_id": "inst-1",
                        "side": "buy",
                        "order_type": "market",
                        "quantity": 1.0,
                        "wallet_public_id": "wallet-1",
                        "idempotency_key": "idem-dup-sqlite",
                    },
                )
            )
        assert (answer["success"], answer["error_code"]) == (False, "idempotency_key_reused")
        assert answer["details"] == {
            "outcome": "unknown",
            "payload_matches": None,
            "send_again": False,
        }
        repo.insert_trade_command.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "orig",
        [
            _McpCheckOrigError("new row violates check constraint"),
            _McpPgUniqueOrigError("execution_plans_pkey"),
            _McpPgUniqueOrigError("uq_ep_idempotency_key_v2"),
        ],
    )
    async def test_plan_integrity_error_other_than_idempotency_is_sanitized(
        self, orig: Exception
    ) -> None:
        """Non-idempotency integrity failures surface as a fixed 500 message.

        Given: ``insert_execution_plan`` raises :class:`IntegrityError` for a
            CHECK constraint or a unique constraint other than
            ``uq_ep_idempotency_key``, with SQL and bound parameters attached,
        When: the write tool runs,
        Then: the client sees neither a misleading 409 nor the raw SQL or
            parameters, only the fixed 500 message chained to the original.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(
            side_effect=IntegrityError(
                "INSERT INTO execution_plans (idempotency_key) VALUES ($1)",
                params=("secret-param-value",),
                orig=orig,
            )
        )
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        with pytest.raises(ToolError) as exc:
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-broken",
                },
            )
        message = str(exc.value)
        assert "Failed to create order" in message
        assert "INSERT" not in message
        assert "secret-param-value" not in message
        assert "Idempotency key already used" not in message
        anticipated = exc.value.__cause__
        assert isinstance(anticipated, ToolError)
        http_cause = anticipated.__cause__
        assert isinstance(http_cause, HTTPException)
        assert http_cause.status_code == 500
        assert isinstance(http_cause.__cause__, IntegrityError)

    @pytest.mark.asyncio
    async def test_integrity_error_with_none_orig_is_sanitized(self) -> None:
        """IntegrityError without a driver exception surfaces as a fixed 500.

        Given: an IntegrityError where ``exc.orig`` is ``None``
            (rare — usually means SQLAlchemy synthesized the error
            itself rather than wrapping a driver-level one),
        When: the write tool runs,
        Then: the structured inspection has nothing to check, so it is
            not treated as a reused key and the client sees the fixed
            500 message instead of the raw error.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(
            side_effect=IntegrityError("synthetic", params=None, orig=None)
        )
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        with pytest.raises(ToolError) as exc:
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-none-orig",
                },
            )
        assert "Failed to create order" in str(exc.value)
        assert "synthetic" not in str(exc.value)

    @pytest.mark.asyncio
    async def test_command_insert_failure_compensates_plan_to_failed(self) -> None:
        """Command-insert failure → plan is flipped to ``status='failed'``.

        Given: the plan insert succeeds but the trade-command insert
            raises,
        When: ``submit_manual_order`` runs,
        Then: the tool calls ``update_execution_plan_status`` with
            ``new_status='failed'``, preventing an orphaned pending plan —
            matches REST ``create_order`` compensation in order_routes.py —
            and answers that the outcome is unknown, without the error text.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(side_effect=RuntimeError("broker down"))
        repo.update_execution_plan_status = AsyncMock(return_value=2)
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        answer = _decode_envelope(
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-cmd-fail",
                },
            )
        )
        assert (answer["success"], answer["error_code"]) == (False, "order_outcome_unknown")
        assert answer["details"]["send_again"] is False
        assert "broker down" not in json.dumps(answer)
        repo.update_execution_plan_status.assert_awaited_once()
        compensation_kwargs = repo.update_execution_plan_status.await_args.kwargs
        assert compensation_kwargs["public_id"] == "plan-pid"
        assert compensation_kwargs["new_status"] == "failed"
        assert compensation_kwargs["last_error"] == "MCP TradeCommand insert failed: broker down"
        plan_row = repo.insert_execution_plan.await_args.args[0]
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert is_uuid7(compensation_kwargs["session_id"])
        assert compensation_kwargs["session_id"] == plan_row["session_id"]
        assert compensation_kwargs["sequence_id"] == cmd_row["sequence_id"] + 1

    @pytest.mark.asyncio
    async def test_compensation_failure_still_answers_outcome_unknown(self) -> None:
        """If plan-status compensation itself fails, the answer stays "unknown".

        Given: command insert fails AND the compensation call
            (``update_execution_plan_status``) also fails,
        When: the tool runs,
        Then: the caller is told the outcome is unknown and not to send
            again — the compensation failure is logged but does not
            change the answer, and no error text leaks.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(side_effect=RuntimeError("broker down"))
        repo.update_execution_plan_status = AsyncMock(
            side_effect=RuntimeError("compensation blew up")
        )
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        answer = _decode_envelope(
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-dbl-fail",
                },
            )
        )
        assert (answer["success"], answer["error_code"]) == (False, "order_outcome_unknown")
        assert "broker down" not in json.dumps(answer)
        assert "compensation blew up" not in json.dumps(answer)

    @pytest.mark.asyncio
    async def test_wallet_out_of_scope_rejects_before_any_write(self) -> None:
        """Wallet not in scope → tool rejects before plan + command inserts.

        Given: the repository's ``list_accessible_wallets_for_operators``
            returns a set that does NOT include the target wallet,
        When: ``submit_manual_order`` is dispatched,
        Then: a ``wallet_out_of_scope`` envelope comes back AND neither
            ``insert_execution_plan`` nor ``insert_trade_command`` is
            invoked — the scope gate fails closed before any write.
            Guards against regressions where a wiring refactor might
            accidentally bypass :func:`validate_user_wallet_scope`.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-other"}]
        )
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        answer = _decode_envelope(
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-scope-fail",
                },
            )
        )
        assert (answer["success"], answer["error_code"]) == (False, "wallet_out_of_scope")
        assert answer["details"]["outcome"] == "refused_before_sending"
        repo.insert_execution_plan.assert_not_called()
        repo.insert_trade_command.assert_not_called()

    @pytest.mark.asyncio
    async def test_operator_out_of_scope_rejects_before_any_write(self) -> None:
        """Caller-supplied operator outside claims → reject before any write.

        Given: the caller picks an ``operator_public_id`` that is not
            in their authenticated ``operator_public_ids``,
        When: ``submit_manual_order`` is dispatched,
        Then: an ``operator_out_of_scope`` envelope comes back AND no
            DB calls fire (not even the scope-gate wallet lookup) —
            the operator gate short-circuits first. Closes the
            cross-operator attribution bypass.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock()
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        answer = _decode_envelope(
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-op-fail",
                    "operator_public_id": "op-NOT-MINE",
                },
            )
        )
        assert (answer["success"], answer["error_code"]) == (False, "operator_out_of_scope")
        assert answer["details"]["outcome"] == "refused_before_sending"
        repo.list_accessible_wallets_for_operators.assert_not_called()
        repo.insert_execution_plan.assert_not_called()
        repo.insert_trade_command.assert_not_called()

    @pytest.mark.asyncio
    async def test_ai_review_citation_threads_through_to_caps_enforcer_guard(self) -> None:
        """Valid ai_review_public_id citation lands on the caps-guard submission.

        ``ai_review_public_id`` is a runtime-only signal on
        :class:`TradeCommandSubmission` consumed by
        :meth:`TradingCapsEnforcer.guard` to fire
        ``bus.caps_violation_after_ai_approve`` on cap reject; it is
        intentionally NOT persisted on the trade_command row. The test
        captures the submission via the enforcer to verify the field
        threaded all the way through ``_prepare_manual_order``.

        Given: a caller submits a manual order citing an
            ``ai_review_public_id`` whose row exists, is owned by the
            caller, matches the submission's wallet, and is in
            ``status='resolved_approved'``,
        When: ``submit_manual_order`` runs,
        Then: the citation passes validation AND the
            :class:`TradeCommandSubmission` handed to
            ``enforcer.guard`` carries ``ai_review_public_id``.
        """
        review_pid = "019be5fa-5fda-7000-8000-0000000000a1"
        captured: dict[str, Any] = {}

        class _Ctx:
            async def __aenter__(self) -> Guard:
                return _stub_mcp_guard()

            async def __aexit__(self, *_args: Any) -> None:
                return None

        def _guard_capturing(submission: Any) -> _Ctx:
            captured["submission"] = submission
            return _Ctx()

        enforcer = MagicMock()
        enforcer.guard = MagicMock(side_effect=_guard_capturing)
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock(return_value=(1, "plan-pid"))
        repo.insert_trade_command = AsyncMock(return_value=(2, "cmd-pid"))
        repo.get_ai_review = AsyncMock(
            return_value={
                "public_id": review_pid,
                "user_public_id": "user-1",
                "wallet_public_id": "wallet-1",
                "instrument_public_id": "inst-1",
                "status": "resolved_approved",
            }
        )
        _allow_wallet(repo)
        server = _build_server(repository=repo, caps_enforcer=enforcer)
        await call_raw_tool(
            server,
            "submit_manual_order",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "side": "buy",
                "order_type": "market",
                "quantity": 1.0,
                "wallet_public_id": "wallet-1",
                "idempotency_key": "idem-cit-ok",
                "ai_review_public_id": review_pid,
            },
        )
        repo.get_ai_review.assert_awaited_once_with(review_pid)
        assert captured["submission"].ai_review_public_id == review_pid

    @pytest.mark.asyncio
    async def test_ai_review_citation_owner_mismatch_rejects_before_any_write(self) -> None:
        """Citing another user's review is rejected before any write.

        Given: the caller cites an ``ai_review_public_id`` whose owner
            is a different user (the row's ``user_public_id`` does
            not match the caller's),
        When: ``submit_manual_order`` runs,
        Then: an :class:`AiReviewCitationError` surfaces (no plan
            insert, no command insert) so the caller cannot trigger
            ``bus.caps_violation_after_ai_approve`` fanout to an
            unrelated delegate's UI.
        """
        repo = AsyncMock()
        repo.insert_execution_plan = AsyncMock()
        repo.insert_trade_command = AsyncMock()
        repo.get_ai_review = AsyncMock(
            return_value={
                "public_id": "019be5fa-5fda-7000-8000-0000000000a2",
                "user_public_id": "u-OTHER",
                "wallet_public_id": "wallet-1",
                "status": "resolved_approved",
            }
        )
        _allow_wallet(repo)
        server = _build_server(
            repository=repo,
            caps_enforcer=self._make_enforcer_admit(),
        )
        with pytest.raises(ToolError) as exc:
            await call_raw_tool(
                server,
                "submit_manual_order",
                {
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 1.0,
                    "wallet_public_id": "wallet-1",
                    "idempotency_key": "idem-cit-stranger",
                    "ai_review_public_id": "019be5fa-5fda-7000-8000-0000000000a2",
                },
            )
        assert "owner mismatch" in str(exc.value)
        repo.insert_execution_plan.assert_not_called()
        repo.insert_trade_command.assert_not_called()


class TestListOrdersTool:
    """Coverage for the ``list_orders`` MCP tool."""

    @staticmethod
    def _build_repo_with_orders(
        rows: list[dict[str, Any]],
        total: int,
        accessible_wallets: list[str] | None = None,
    ) -> Any:
        repo = AsyncMock()
        repo.get_orders = AsyncMock(return_value=rows)
        repo.get_orders_total_count = AsyncMock(return_value=total)
        if accessible_wallets is None:
            accessible_wallets = ["wallet-1"]
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": w} for w in accessible_wallets]
        )
        return repo

    @pytest.mark.asyncio
    async def test_admit_returns_envelope_with_total_and_orders(self) -> None:
        """Happy path: AI_DELEGATE caller gets order list + total_count."""
        order_row = _ORDER_ROW_FIXTURE.copy()
        repo = self._build_repo_with_orders([order_row], total=42)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_orders", {"limit": 10, "offset": 0})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["total_count"] == 42
        assert envelope["details"]["orders"][0]["public_id"] == order_row["public_id"]

    @pytest.mark.asyncio
    async def test_invalid_status_returns_invalid_argument(self) -> None:
        """Invalid status enum → invalid_argument envelope, no repo call."""
        repo = self._build_repo_with_orders([], total=0)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_orders", {"status": "bogus"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_orders.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_negative_limit_returns_invalid_argument(self) -> None:
        """Negative limit/offset → invalid_argument."""
        repo = self._build_repo_with_orders([], total=0)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_orders", {"limit": -1, "offset": 0})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "invalid_argument"

    @pytest.mark.asyncio
    async def test_wallet_outside_scope_returns_anti_enumeration(self) -> None:
        """Inaccessible wallet → ``order_not_found`` (anti-enumeration)."""
        repo = self._build_repo_with_orders([], total=0, accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_orders", {"wallet_public_id": "wallet-99"})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "order_not_found"
        repo.get_orders.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_role_without_read_orders_returns_permission_denied_envelope(self) -> None:
        """Permission failure surfaces as structured envelope.

        Given: a viewer-shaped role with READ_ORDERS removed from its
            permission set,
        When: the tool dispatches,
        Then: the envelope flag is ``permission_denied`` (NOT a raw
            MCPServer ``ToolError`` from a bare PermissionError).
        """
        repo = self._build_repo_with_orders([], total=0)
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            result = await call_raw_tool(server, "list_orders", {})
            envelope = _decode_envelope(result)
            assert envelope["success"] is False
            assert envelope["error_code"] == "permission_denied"
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_narrow_token_returns_permission_denied_envelope(self) -> None:
        """Envelope path enforces a token grant narrower than its role.

        Given: An AI delegate role that grants READ_ORDERS but a token
            scoped only to READ_MARKET_DATA,
        When: The list-orders tool checks its effective permission,
        Then: It returns permission_denied without querying orders.
        """
        repo = self._build_repo_with_orders([], total=0)
        claims = _make_claims(permissions=[Permission.READ_MARKET_DATA.value])
        server = _build_server(repository=repo, claims=claims)
        result = await call_raw_tool(server, "list_orders", {})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "permission_denied"
        repo.get_orders.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository surfaces structured envelope."""
        server = _build_server(repository=None)
        result = await call_raw_tool(server, "list_orders", {})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_limit_clamps_to_cap(self) -> None:
        """Caller passing limit=10000 is clamped to the 200 ceiling."""
        repo = self._build_repo_with_orders([], total=0)
        server = _build_server(repository=repo)
        await call_raw_tool(server, "list_orders", {"limit": 10000})
        kwargs = repo.get_orders.await_args.kwargs
        assert kwargs["limit"] == 200

    @pytest.mark.asyncio
    async def test_admin_with_no_wallet_passes_none_filter(self) -> None:
        """ADMIN with no explicit wallet → repo gets ``wallet_public_ids=None``."""
        repo = AsyncMock()
        repo.get_orders = AsyncMock(return_value=[])
        repo.get_orders_total_count = AsyncMock(return_value=0)
        admin_claims = _make_claims(role=UserRole.ADMIN, user_public_id="admin-1")
        server = _build_server(repository=repo, claims=admin_claims)
        await call_raw_tool(server, "list_orders", {})
        kwargs = repo.get_orders.await_args.kwargs
        assert kwargs["wallet_public_ids"] is None
        repo.list_accessible_wallets_for_operators.assert_not_called()

    @pytest.mark.asyncio
    async def test_admin_with_explicit_wallet_passes_single_id(self) -> None:
        """ADMIN with explicit ``wallet_public_id`` skips the accessible lookup."""
        repo = AsyncMock()
        repo.get_orders = AsyncMock(return_value=[])
        repo.get_orders_total_count = AsyncMock(return_value=0)
        admin_claims = _make_claims(role=UserRole.ADMIN, user_public_id="admin-1")
        server = _build_server(repository=repo, claims=admin_claims)
        await call_raw_tool(server, "list_orders", {"wallet_public_id": "wallet-admin-target"})
        kwargs = repo.get_orders.await_args.kwargs
        assert kwargs["wallet_public_ids"] == ["wallet-admin-target"]
        repo.list_accessible_wallets_for_operators.assert_not_called()

    @pytest.mark.asyncio
    async def test_non_admin_with_in_scope_wallet_passes_single_id(self) -> None:
        """Non-admin caller with a wallet inside scope → repo gets ``[that wallet]``."""
        repo = self._build_repo_with_orders([], total=0, accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo)
        await call_raw_tool(server, "list_orders", {"wallet_public_id": "wallet-1"})
        kwargs = repo.get_orders.await_args.kwargs
        assert kwargs["wallet_public_ids"] == ["wallet-1"]


class TestGetOrderStatusTool:
    """Coverage for the ``get_order_status`` MCP tool."""

    @pytest.mark.asyncio
    async def test_returns_full_envelope_with_executions(self) -> None:
        """Happy path: order found → envelope carries order + execution_history."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        repo.get_trade_command_by_public_id = AsyncMock(
            return_value={
                "public_id": "cmd-1",
                "plan_public_id": "plan-1",
                "wallet_public_id": "wallet-1",
            }
        )
        order_row = _ORDER_ROW_FIXTURE.copy()
        repo.get_order_by_command_public_id = AsyncMock(return_value=order_row)
        repo.get_executions_for_order = AsyncMock(return_value=[_EXEC_ROW_FIXTURE.copy()])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "get_order_status", {"command_public_id": "cmd-1"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["order"]["public_id"] == order_row["public_id"]
        assert len(envelope["details"]["execution_history"]) == 1

    @pytest.mark.asyncio
    async def test_unknown_command_returns_order_not_found(self) -> None:
        """Unknown command → ``order_not_found`` envelope (anti-enumeration)."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        repo.get_trade_command_by_public_id = AsyncMock(return_value=None)
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server, "get_order_status", {"command_public_id": "cmd-missing"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "order_not_found"

    @pytest.mark.asyncio
    async def test_command_in_other_wallet_returns_order_not_found(self) -> None:
        """Command exists but its wallet is outside caller's scope."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        repo.get_trade_command_by_public_id = AsyncMock(
            return_value={
                "public_id": "cmd-x",
                "plan_public_id": "plan-x",
                "wallet_public_id": "wallet-other",
            }
        )
        repo.get_order_by_command_public_id = AsyncMock(return_value=None)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "get_order_status", {"command_public_id": "cmd-x"})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "order_not_found"
        repo.get_order_by_command_public_id.assert_not_called()

    @pytest.mark.asyncio
    async def test_role_without_read_orders_returns_permission_denied_envelope(self) -> None:
        """get_order_status permission failure also envelope-wrapped."""
        repo = AsyncMock()
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            result = await call_raw_tool(server, "get_order_status", {"command_public_id": "cmd-x"})
            envelope = _decode_envelope(result)
            assert envelope["error_code"] == "permission_denied"
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """get_order_status pre-lifespan also envelope-wrapped."""
        server = _build_server(repository=None)
        result = await call_raw_tool(server, "get_order_status", {"command_public_id": "cmd-x"})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_pending_dispatch_returns_synthetic_envelope(self) -> None:
        """Command exists but order not ACK'd → ``status='pending_dispatch'``."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        repo.get_trade_command_by_public_id = AsyncMock(
            return_value={
                "public_id": "cmd-pending",
                "plan_public_id": "plan-pending",
                "wallet_public_id": "wallet-1",
                "status": "expired",
                "last_error": "expired by outbox dispatch TTL: the trader refuses all orders",
            }
        )
        repo.get_order_by_command_public_id = AsyncMock(return_value=None)
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server, "get_order_status", {"command_public_id": "cmd-pending"}
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["status"] == "pending_dispatch"
        assert envelope["details"]["command_status"] == "expired"
        assert envelope["details"]["last_error"] == (
            "expired by outbox dispatch TTL: the trader refuses all orders"
        )
        assert envelope["details"]["plan_public_id"] == "plan-pending"
        assert envelope["details"]["execution_history"] == []
        repo.get_executions_for_order.assert_not_called()


def _decode_envelope(result: Any) -> dict[str, Any]:
    """Pull the JSON envelope out of a ``CallToolResult``."""
    if isinstance(result, tuple):
        result = result[1]
    text_blocks = [c.text for c in result.content if hasattr(c, "text")]
    payload = "\n".join(text_blocks)
    decoded: dict[str, Any] = json.loads(payload)
    return decoded


_ORDER_ROW_FIXTURE: dict[str, Any] = {
    "public_id": "order-1",
    "timestamp": datetime.now(UTC),
    "session_id": "s",
    "sequence_id": 1,
    "instrument": "BTC-USD",
    "exchange": "kraken",
    "mode": "live",
    "client_order_id": "cid",
    "exchange_order_id": "ex",
    "created_at": datetime.now(UTC),
    "updated_at": None,
    "side": "buy",
    "order_type": "limit",
    "price": 50000.0,
    "size": 1.0,
    "filled_size": 0.0,
    "average_price": None,
    "status": "open",
    "time_in_force": None,
    "error": None,
    "leverage": None,
    "reduce_only": False,
    "wallet_public_id": "wallet-1",
    "operator_public_id": "op-1",
    "plan_public_id": "plan-1",
}


_EXEC_ROW_FIXTURE: dict[str, Any] = {
    "public_id": "exe-1",
    "timestamp": datetime.now(UTC),
    "session_id": "s",
    "sequence_id": 2,
    "trade_id": "trade-1",
    "exchange_order_id": "ex",
    "client_order_id": "cid",
    "instrument": "BTC-USD",
    "exchange": "kraken",
    "side": "buy",
    "size": 0.5,
    "price": 50000.0,
    "fee": 0.0,
    "fee_asset": "USD",
    "status": "ok",
    "executed_at": datetime.now(UTC),
    "wallet_public_id": "wallet-1",
    "operator_public_id": "op-1",
    "liquidity_role": "taker",
}


_POSITION_ROW_FIXTURE: dict[str, Any] = {
    "public_id": "pos-1",
    "timestamp": datetime.now(UTC),
    "session_id": "s",
    "sequence_id": 3,
    "instrument": "BTC-USD",
    "instrument_public_id": "inst-1",
    "exchange": "kraken",
    "mode": "live",
    "quantity": 1.5,
    "average_price": 49500.0,
    "unrealized_pnl": 750.0,
    "realized_pnl": 100.0,
    "mark_price": 50000.0,
    "marked_at": datetime.now(UTC),
    "source_venue_event_id": 42,
    "position_cycle_public_id": "cycle-1",
    "wallet_public_id": "wallet-1",
}


def _venue_account_state_row(
    *,
    public_id: str = "acct-1",
    exchange: str = "kraken",
    wallet_public_id: str = "wallet-1",
) -> VenueAccountStateRow:
    """Build a fresh, authoritative ``VenueAccountStateRow`` fixture.

    Observation timestamps sit in the past and ``authoritative_until`` in
    the future so :func:`build_portfolio_account_state` derives
    ``effective_status="observed"`` (``is_authoritative=True``).
    """
    now = datetime.now(UTC)
    return VenueAccountStateRow(
        wallet_public_id=wallet_public_id,
        exchange=exchange,
        mode="live",
        sync_status="observed",
        balance_status="observed",
        position_status="observed",
        valuation_status="native_only",
        balances_json=json.dumps(
            [{"currency": "USD", "total": 1000.0, "free": 900.0, "used": 100.0}]
        ),
        open_positions_json=json.dumps([]),
        balance_observed_at=now - timedelta(minutes=1),
        position_observed_at=now - timedelta(minutes=1),
        current_attempt_observation_id=1,
        balance_payload_source_observation_id=1,
        position_payload_source_observation_id=1,
        authoritative_until=now + timedelta(hours=1),
        error=None,
        public_id=public_id,
        timestamp=now,
        session_id="s",
        sequence_id=5,
    )


def _reconciliation_read_context(
    account_state: VenueAccountStateRow,
    *,
    duplicate_active_rows: bool = False,
) -> PortfolioReconciliationReadContextRow:
    """Build a no-state reconciliation context around one venue account."""
    return PortfolioReconciliationReadContextRow(
        account_state=account_state,
        duplicate_active_rows=duplicate_active_rows,
        state=None,
        observations=[],
        config=None,
        latest_ordered_observation_id=None,
        latest_appended_observation_id=None,
        open_drift_episode=None,
        spot_anchor=None,
    )


_POSITION_CYCLE_ROW_FIXTURE: dict[str, Any] = {
    "public_id": "cycle-1",
    "timestamp": datetime.now(UTC),
    "session_id": "s",
    "sequence_id": 4,
    "instrument_public_id": "inst-1",
    "exchange": "kraken",
    "mode": "live",
    "shard_key": "kraken.BTC-USD.live",
    "wallet_public_id": "wallet-1",
    "operator_public_id": "op-1",
    "direction": "long",
    "max_qty": 2.0,
    "status": "open",
    "opened_at": datetime.now(UTC),
    "closed_at": None,
    "opening_command_public_id": "cmd-open",
    "closing_command_public_id": None,
}


class TestListPositionsTool:
    """Coverage for the ``list_positions`` MCP tool."""

    @staticmethod
    def _build_repo_with_positions(
        rows: list[dict[str, Any]],
        accessible_wallets: list[str] | None = None,
    ) -> Any:
        repo = AsyncMock()
        repo.get_positions = AsyncMock(return_value=rows)
        if accessible_wallets is None:
            accessible_wallets = ["wallet-1"]
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": w} for w in accessible_wallets]
        )
        return repo

    @pytest.mark.asyncio
    async def test_happy_path_returns_positions_envelope(self) -> None:
        """Happy path: AI_DELEGATE caller gets a position list + count."""
        position_row = _POSITION_ROW_FIXTURE.copy()
        repo = self._build_repo_with_positions([position_row])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_positions", {})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["count"] == 1
        position = envelope["details"]["positions"][0]
        assert position["public_id"] == position_row["public_id"]
        assert position["mark_as_of"] is None
        assert position["mark_stale"] is False

    @pytest.mark.asyncio
    async def test_serialised_timestamp_is_iso_string(self) -> None:
        """JSON envelope cannot carry raw datetimes; ISO string."""
        position_row = _POSITION_ROW_FIXTURE.copy()
        repo = self._build_repo_with_positions([position_row])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_positions", {})
        envelope = _decode_envelope(result)
        timestamp = envelope["details"]["positions"][0]["timestamp"]
        assert isinstance(timestamp, str)
        assert "T" in timestamp

    @pytest.mark.asyncio
    async def test_post_fetch_exchange_filter(self) -> None:
        """``exchange`` filter prunes rows post-fetch (repo has no native filter)."""
        kraken_row = _POSITION_ROW_FIXTURE.copy()
        kraken_futures_row = _POSITION_ROW_FIXTURE.copy()
        kraken_futures_row["public_id"] = "pos-2"
        kraken_futures_row["exchange"] = "kraken_futures"
        repo = self._build_repo_with_positions([kraken_row, kraken_futures_row])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_positions", {"exchange": "kraken_futures"})
        envelope = _decode_envelope(result)
        assert envelope["details"]["count"] == 1
        assert envelope["details"]["positions"][0]["public_id"] == "pos-2"

    @pytest.mark.asyncio
    async def test_post_fetch_instrument_filter(self) -> None:
        """``instrument`` filter prunes rows post-fetch."""
        btc_row = _POSITION_ROW_FIXTURE.copy()
        eth_row = _POSITION_ROW_FIXTURE.copy()
        eth_row["public_id"] = "pos-eth"
        eth_row["instrument"] = "ETH-USD"
        repo = self._build_repo_with_positions([btc_row, eth_row])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_positions", {"instrument": "ETH-USD"})
        envelope = _decode_envelope(result)
        assert envelope["details"]["count"] == 1
        assert envelope["details"]["positions"][0]["instrument"] == "ETH-USD"

    @pytest.mark.asyncio
    async def test_wallet_outside_scope_returns_anti_enumeration(self) -> None:
        """Inaccessible wallet → ``position_not_found`` (anti-enumeration)."""
        repo = self._build_repo_with_positions([], accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_positions", {"wallet_public_id": "wallet-99"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "position_not_found"
        repo.get_positions.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_role_without_read_positions_returns_permission_denied_envelope(self) -> None:
        """Permission failure surfaces as structured envelope."""
        repo = self._build_repo_with_positions([])
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            result = await call_raw_tool(server, "list_positions", {})
            envelope = _decode_envelope(result)
            assert envelope["success"] is False
            assert envelope["error_code"] == "permission_denied"
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository surfaces structured envelope."""
        server = _build_server(repository=None)
        result = await call_raw_tool(server, "list_positions", {})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_admin_with_no_wallet_passes_none_filter(self) -> None:
        """ADMIN with no explicit wallet → repo gets ``wallet_public_ids=None``."""
        repo = AsyncMock()
        repo.get_positions = AsyncMock(return_value=[])
        admin_claims = _make_claims(role=UserRole.ADMIN, user_public_id="admin-1")
        server = _build_server(repository=repo, claims=admin_claims)
        await call_raw_tool(server, "list_positions", {})
        kwargs = repo.get_positions.await_args.kwargs
        assert kwargs["wallet_public_ids"] is None
        repo.list_accessible_wallets_for_operators.assert_not_called()

    @pytest.mark.asyncio
    async def test_non_admin_with_in_scope_wallet_passes_single_id(self) -> None:
        """Non-admin caller with a wallet inside scope → repo gets ``[that wallet]``."""
        repo = self._build_repo_with_positions([], accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo)
        await call_raw_tool(server, "list_positions", {"wallet_public_id": "wallet-1"})
        kwargs = repo.get_positions.await_args.kwargs
        assert kwargs["wallet_public_ids"] == ["wallet-1"]


class TestListVenueAccountStatesTool:
    """Coverage for the ``list_venue_account_states`` MCP tool (PnL Phase 3)."""

    @staticmethod
    def _build_repo(
        rows: list[VenueAccountStateRow],
        accessible_wallets: list[str] | None = None,
    ) -> Any:
        """Build an AsyncMock repo wired for the venue-account-state read path."""
        repo = AsyncMock()
        repo.get_venue_account_states = AsyncMock()
        repo.get_portfolio_reconciliation_read_contexts = AsyncMock(
            return_value=[_reconciliation_read_context(row) for row in rows]
        )
        if accessible_wallets is None:
            accessible_wallets = ["wallet-1"]
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": w} for w in accessible_wallets]
        )
        return repo

    @pytest.mark.asyncio
    async def test_ai_delegate_without_permission_returns_permission_denied(self) -> None:
        """AI_DELEGATE lacks READ_ACCOUNT_STATE → permission_denied envelope."""
        repo = self._build_repo([_venue_account_state_row()])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_venue_account_states", {})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "permission_denied"
        repo.get_portfolio_reconciliation_read_contexts.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_operator_happy_path_returns_mapped_states(self) -> None:
        """OPERATOR caller → success with fail-closed-mapped account states."""
        repo = self._build_repo([_venue_account_state_row()])
        server = _build_server(repository=repo, claims=_make_claims(role=UserRole.OPERATOR))
        result = await call_raw_tool(server, "list_venue_account_states", {})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["count"] == 1
        state = envelope["details"]["account_states"][0]
        assert state["public_id"] == "acct-1"
        assert state["effective_status"] == "observed"
        assert state["is_authoritative"] is True
        assert state["sync_status"] == "observed"
        assert state["reconciliation"]["effective_status"] == "incomplete"
        assert state["reconciliation"]["is_authoritative"] is False
        repo.get_portfolio_reconciliation_read_contexts.assert_awaited_once_with(["wallet-1"])
        repo.get_venue_account_states.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_duplicate_active_rows_corrupt_whole_account_state(self) -> None:
        """Loader-detected multiplicity fails closed identically on MCP.

        Given: A coherent observed account row inside an ambiguous active
            read context.
        When: The account-state MCP tool renders that context.
        Then: Both account and reconciliation truth are corrupt and
            non-authoritative, with account payloads cleared.
        """
        row = _venue_account_state_row()
        repo = self._build_repo([row])
        repo.get_portfolio_reconciliation_read_contexts = AsyncMock(
            return_value=[
                _reconciliation_read_context(
                    row,
                    duplicate_active_rows=True,
                )
            ]
        )
        server = _build_server(repository=repo, claims=_make_claims(role=UserRole.OPERATOR))

        result = await call_raw_tool(server, "list_venue_account_states", {})

        envelope = _decode_envelope(result)
        state = envelope["details"]["account_states"][0]
        assert state["effective_status"] == "corrupt"
        assert state["is_authoritative"] is False
        assert state["balances"] is None
        assert state["open_positions"] is None
        assert state["reconciliation"]["effective_status"] == "corrupt"
        assert state["reconciliation"]["is_authoritative"] is False

    @pytest.mark.asyncio
    async def test_wallet_outside_scope_returns_account_state_not_found(self) -> None:
        """Inaccessible wallet → account_state_not_found (anti-enumeration)."""
        repo = self._build_repo([], accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo, claims=_make_claims(role=UserRole.OPERATOR))
        result = await call_raw_tool(
            server, "list_venue_account_states", {"wallet_public_id": "wallet-99"}
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "account_state_not_found"
        repo.get_portfolio_reconciliation_read_contexts.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_empty_result_returns_success_with_empty_list(self) -> None:
        """No rows → success with an empty account-state list."""
        repo = self._build_repo([], accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo, claims=_make_claims(role=UserRole.OPERATOR))
        result = await call_raw_tool(server, "list_venue_account_states", {})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["count"] == 0
        assert envelope["details"]["account_states"] == []
        repo.get_portfolio_reconciliation_read_contexts.assert_awaited_once_with(["wallet-1"])

    @pytest.mark.asyncio
    async def test_post_fetch_exchange_filter(self) -> None:
        """``exchange`` filter prunes rows post-fetch (repo has no native filter)."""
        kraken = _venue_account_state_row(public_id="acct-kraken", exchange="kraken")
        futures = _venue_account_state_row(public_id="acct-futures", exchange="kraken_futures")
        repo = self._build_repo([kraken, futures], accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo, claims=_make_claims(role=UserRole.OPERATOR))
        result = await call_raw_tool(
            server, "list_venue_account_states", {"exchange": "kraken_futures"}
        )
        envelope = _decode_envelope(result)
        assert envelope["details"]["count"] == 1
        assert envelope["details"]["account_states"][0]["exchange"] == "kraken_futures"
        repo.get_portfolio_reconciliation_read_contexts.assert_awaited_once_with(["wallet-1"])

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository surfaces a structured envelope for an authorized role."""
        server = _build_server(repository=None, claims=_make_claims(role=UserRole.OPERATOR))
        result = await call_raw_tool(server, "list_venue_account_states", {})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"


class TestGetPositionCycleTool:
    """Coverage for the ``get_position_cycle`` MCP tool."""

    @pytest.mark.asyncio
    async def test_happy_path_returns_full_cycle(self) -> None:
        """Cycle found in caller's scope → envelope carries the full row."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        cycle_row = _POSITION_CYCLE_ROW_FIXTURE.copy()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle_row)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "get_position_cycle", {"cycle_public_id": "cycle-1"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["position_cycle"]["public_id"] == cycle_row["public_id"]
        assert envelope["details"]["position_cycle"]["status"] == "open"

    @pytest.mark.asyncio
    async def test_serialised_datetime_fields_are_iso_strings(self) -> None:
        """``timestamp``, ``opened_at``, and ``closed_at`` ISO-stringified."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        cycle_row = _POSITION_CYCLE_ROW_FIXTURE.copy()
        cycle_row["closed_at"] = datetime.now(UTC)
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle_row)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "get_position_cycle", {"cycle_public_id": "cycle-1"})
        envelope = _decode_envelope(result)
        cycle = envelope["details"]["position_cycle"]
        assert isinstance(cycle["timestamp"], str)
        assert "T" in cycle["timestamp"]
        assert isinstance(cycle["opened_at"], str)
        assert "T" in cycle["opened_at"]
        assert isinstance(cycle["closed_at"], str)
        assert "T" in cycle["closed_at"]

    @pytest.mark.asyncio
    async def test_open_cycle_returns_null_closed_at(self) -> None:
        """Open cycle (``closed_at=None``) emitted as JSON null."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        cycle_row = _POSITION_CYCLE_ROW_FIXTURE.copy()
        cycle_row["closed_at"] = None
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle_row)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "get_position_cycle", {"cycle_public_id": "cycle-1"})
        envelope = _decode_envelope(result)
        assert envelope["details"]["position_cycle"]["closed_at"] is None

    @pytest.mark.asyncio
    async def test_unknown_cycle_returns_position_cycle_not_found(self) -> None:
        """Cycle missing → ``position_cycle_not_found`` envelope (anti-enum)."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=None)
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server, "get_position_cycle", {"cycle_public_id": "cycle-missing"}
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "position_cycle_not_found"

    @pytest.mark.asyncio
    async def test_cycle_in_other_wallet_returns_position_cycle_not_found(self) -> None:
        """Cycle exists but its wallet outside caller's scope → not_found."""
        repo = AsyncMock()
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": "wallet-1"}]
        )
        cycle_row = _POSITION_CYCLE_ROW_FIXTURE.copy()
        cycle_row["wallet_public_id"] = "wallet-other"
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle_row)
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "get_position_cycle", {"cycle_public_id": "cycle-1"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "position_cycle_not_found"

    @pytest.mark.asyncio
    async def test_admin_sees_any_cycle(self) -> None:
        """ADMIN bypass: cycle in unfamiliar wallet still resolves."""
        repo = AsyncMock()
        cycle_row = _POSITION_CYCLE_ROW_FIXTURE.copy()
        cycle_row["wallet_public_id"] = "wallet-other"
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle_row)
        admin_claims = _make_claims(role=UserRole.ADMIN, user_public_id="admin-1")
        server = _build_server(repository=repo, claims=admin_claims)
        result = await call_raw_tool(server, "get_position_cycle", {"cycle_public_id": "cycle-1"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["position_cycle"]["wallet_public_id"] == "wallet-other"
        repo.list_accessible_wallets_for_operators.assert_not_called()

    @pytest.mark.asyncio
    async def test_role_without_read_positions_returns_permission_denied_envelope(self) -> None:
        """Permission failure surfaces as structured envelope."""
        repo = AsyncMock()
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            result = await call_raw_tool(
                server, "get_position_cycle", {"cycle_public_id": "cycle-1"}
            )
            envelope = _decode_envelope(result)
            assert envelope["error_code"] == "permission_denied"
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository surfaces structured envelope."""
        server = _build_server(repository=None)
        result = await call_raw_tool(server, "get_position_cycle", {"cycle_public_id": "cycle-1"})
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"


_PLAN_ROW_FIXTURE: dict[str, Any] = {
    "public_id": "plan-1",
    "timestamp": datetime.now(UTC),
    "session_id": "s",
    "sequence_id": 5,
    "plan_type": "manual_once",
    "created_by_user_id": "user-1",
    "created_by_strategy": None,
    "created_via": "api",
    "instrument_public_id": "inst-1",
    "exchange": "kraken",
    "mode": "live",
    "shard_key": "kraken.BTC-USD.live",
    "wallet_public_id": "wallet-1",
    "operator_public_id": "op-1",
    "side": "buy",
    "total_quantity": 1.0,
    "filled_quantity": 0.0,
    "parent_plan_public_id": None,
    "position_cycle_public_id": None,
    "params": {},
    "status": "cancel_requested",
    "created_at": datetime.now(UTC),
    "started_at": None,
    "completed_at": None,
    "expires_at": None,
    "cancel_requested_at": datetime.now(UTC),
    "last_evaluated_at": None,
    "last_error": None,
    "idempotency_key": "create-key",
    "cancel_idempotency_key": "cancel-key-1",
}


class TestCancelOrderTool:
    """Coverage for the ``cancel_order`` MCP write tool."""

    @staticmethod
    def _enforcer_admit() -> Any:

        @asynccontextmanager
        async def _admit(submission: Any) -> Any:
            del submission
            yield None

        enforcer = MagicMock(spec=TradingCapsEnforcer)
        enforcer.guard = _admit
        return enforcer

    @pytest.mark.asyncio
    async def test_happy_path_returns_updated_plan(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Cancel succeeds → envelope carries the updated plan row."""
        plan = _PLAN_ROW_FIXTURE.copy()

        async def _ok(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            return plan

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _ok)
        result = await call_raw_tool(
            server,
            "cancel_order",
            {"plan_public_id": "plan-1", "idempotency_key": "k-1"},
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["plan"]["public_id"] == "plan-1"
        assert envelope["details"]["plan"]["status"] == "cancel_requested"
        assert envelope["details"]["plan"]["cancel_idempotency_key"] == "cancel-key-1"

    @pytest.mark.asyncio
    async def test_empty_idempotency_key_returns_invalid_argument(self) -> None:
        """Empty key → invalid_argument envelope, no service call."""
        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": ""}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "invalid_argument"

    @pytest.mark.asyncio
    async def test_role_without_cancel_orders_returns_permission_denied(self) -> None:
        """Permission failure surfaces as structured envelope."""
        repo = AsyncMock()
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: self._enforcer_admit(),
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            result = await call_raw_tool(
                server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
            )
            envelope = _decode_envelope(result)
            assert envelope["error_code"] == "permission_denied"
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository surfaces structured envelope."""
        server = _build_server(repository=None, caps_enforcer=self._enforcer_admit())
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_pre_lifespan_caps_enforcer_returns_service_unavailable(self) -> None:
        """Caps enforcer not yet wired → service_unavailable envelope."""
        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=None)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_plan_not_found_returns_order_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """:class:`PlanNotFoundError` → ``order_not_found`` envelope."""

        async def _miss(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanNotFoundError("plan-missing")

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _miss)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-missing", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "order_not_found"

    @pytest.mark.asyncio
    async def test_scope_error_collapses_to_order_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """:class:`PlanScopeError` collapses to ``order_not_found`` (anti-enum)."""

        async def _scope(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanScopeError("plan-other-tenant")

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _scope)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-other-tenant", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "order_not_found"

    @pytest.mark.asyncio
    async def test_terminal_plan_returns_already_terminal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Terminal plan → ``already_terminal`` envelope with status detail."""

        async def _term(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanAlreadyTerminalError("plan-1", "cancelled")

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _term)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "already_terminal"
        assert envelope["details"]["status"] == "cancelled"

    @pytest.mark.asyncio
    async def test_cancel_in_progress_returns_specific_code(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """:class:`PlanCancelInProgressError` → ``cancel_in_progress`` envelope."""

        async def _inprog(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanCancelInProgressError("plan-1")

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _inprog)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k-new"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "cancel_in_progress"

    @pytest.mark.asyncio
    async def test_idempotency_key_mismatch_returns_conflict(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Different key on a plan that has one → ``idempotency_key_conflict``."""

        async def _conflict(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanCancelIdempotencyKeyMismatchError("plan-1")

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(
            cancel_service.PlansCancelService, "cancel_by_plan_public_id", _conflict
        )
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k-B"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "idempotency_key_conflict"

    @pytest.mark.asyncio
    async def test_concurrent_change_returns_service_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """SCD2 race → ``service_unavailable`` (caller can retry to learn post-race state)."""

        async def _race(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanConcurrentChangeError("plan-1")

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _race)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_oversize_idempotency_key_returns_invalid_argument(self) -> None:
        """idempotency_key > 64 chars rejected at MCP boundary as invalid_argument.

        ``execution_plans.cancel_idempotency_key`` is ``String(64)``.
        Without this guard PostgreSQL surfaces a raw DataError that
        escapes the structured envelope.
        """
        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        result = await call_raw_tool(
            server,
            "cancel_order",
            {"plan_public_id": "plan-1", "idempotency_key": "x" * 65},
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "invalid_argument"
        assert envelope["details"]["max_length"] == 64

    @pytest.mark.asyncio
    async def test_caps_violation_returns_caps_violation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """:class:`CapsViolationError` → ``caps_violation`` envelope with detail."""

        async def _caps(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise CapsViolationError(
                cap_type="cancel_rate", attempted=11, limit=10, detail="too many"
            )

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _caps)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "caps_violation"
        assert envelope["details"]["cap_type"] == "cancel_rate"
        assert envelope["details"]["attempted"] == 11
        assert envelope["details"]["limit"] == 10

    @pytest.mark.asyncio
    async def test_emit_failure_collapses_to_service_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """:class:`PlanCancelEmitError` → ``service_unavailable`` envelope."""

        async def _emit_fail(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            raise cancel_service.PlanCancelEmitError("plan-1", RuntimeError("bus down"))

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(
            cancel_service.PlansCancelService, "cancel_by_plan_public_id", _emit_fail
        )
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_serialised_plan_datetime_fields_are_iso_strings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """JSON envelope cannot carry raw datetimes; ISO strings."""
        plan = _PLAN_ROW_FIXTURE.copy()

        async def _ok(**kwargs: Any) -> dict[str, Any]:
            del kwargs
            return plan

        repo = AsyncMock()
        server = _build_server(repository=repo, caps_enforcer=self._enforcer_admit())
        monkeypatch.setattr(cancel_service.PlansCancelService, "cancel_by_plan_public_id", _ok)
        result = await call_raw_tool(
            server, "cancel_order", {"plan_public_id": "plan-1", "idempotency_key": "k"}
        )
        envelope = _decode_envelope(result)
        plan_payload = envelope["details"]["plan"]
        assert isinstance(plan_payload["timestamp"], str)
        assert "T" in plan_payload["timestamp"]
        assert isinstance(plan_payload["created_at"], str)
        assert isinstance(plan_payload["cancel_requested_at"], str)


_SIGNAL_ROW_FIXTURE: dict[str, Any] = {
    "public_id": "sig-1",
    "timestamp": datetime(2026, 4, 28, 10, 0, 0, tzinfo=UTC),
    "session_id": "s",
    "sequence_id": 5,
    "instrument": "BTC-USD",
    "exchange": "kraken",
    "side": "buy",
    "strength": 0.75,
    "reason": "rsi_oversold",
    "strategy_name": "mean_reversion",
    "price": 50000.0,
    "fired_at": datetime(2026, 4, 28, 9, 59, 30, tzinfo=UTC),
    "wallet_public_id": "wallet-1",
    "operator_public_id": "op-1",
}


_CANDLE_ROW_FIXTURE: dict[str, Any] = {
    "open_at": datetime(2026, 4, 28, 9, 0, 0, tzinfo=UTC),
    "timeframe": "1h",
    "open": 49000.0,
    "high": 50500.0,
    "low": 48800.0,
    "close": 50000.0,
    "volume": 12.5,
    "vwap": 49600.0,
    "trades": 314,
    "public_id": "candle-1",
    "timestamp": datetime(2026, 4, 28, 10, 0, 0, tzinfo=UTC),
    "session_id": "s",
    "sequence_id": 6,
}


class TestGetOhlcvTool:
    """Coverage for the ``get_ohlcv`` MCP tool."""

    @staticmethod
    def _build_repo_with_candles(rows: list[dict[str, Any]]) -> Any:
        repo = AsyncMock()
        repo.get_candles = AsyncMock(return_value=rows)
        return repo

    @pytest.mark.asyncio
    async def test_latest_as_of_returns_descending_envelope(self) -> None:
        """Both since/until omitted → latest-as-of mode; envelope shape."""
        candle = _CANDLE_ROW_FIXTURE.copy()
        repo = self._build_repo_with_candles([candle])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {"exchange": "kraken", "instrument": "BTC-USD", "timeframe": "1h"},
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["mode"] == "latest_as_of"
        candles = envelope["details"]["candles"]
        assert len(candles) == 1
        row = candles[0]
        assert isinstance(row, list)
        assert len(row) == 6
        assert row[0] == candle["open_at"].isoformat()
        repo.get_candles.assert_awaited_once()
        kwargs = repo.get_candles.await_args.kwargs
        assert kwargs["start"] is None
        assert kwargs["end"] is None
        assert kwargs["order"] == "desc"
        assert kwargs["limit"] == 200

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "bounds",
        [{}, {"since": "2026-04-28T08:00:00Z", "until": "2026-04-28T12:00:00Z"}],
        ids=["latest", "range"],
    )
    async def test_reads_the_current_rows_without_a_point_in_time(
        self, bounds: dict[str, str]
    ) -> None:
        """A point in time keeps PostgreSQL from using the index with the timeframe.

        Given: A request for the latest candles or for a range.
        When: The tool reads them.
        Then: It asks for the current rows and names no point in time.
        """
        repo = self._build_repo_with_candles([_CANDLE_ROW_FIXTURE.copy()])
        result = await call_raw_tool(
            _build_server(repository=repo),
            "get_ohlcv",
            {"exchange": "kraken", "instrument": "BTC-USD", "timeframe": "1d", **bounds},
        )
        assert _decode_envelope(result)["success"] is True
        assert repo.get_candles.await_args.kwargs["as_of"] is None

    @pytest.mark.asyncio
    async def test_range_mode_uses_ascending_order(self) -> None:
        """Both since/until supplied → range mode; ASC order, parsed bounds."""
        candle = _CANDLE_ROW_FIXTURE.copy()
        repo = self._build_repo_with_candles([candle])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "timeframe": "1h",
                "since": "2026-04-28T08:00:00Z",
                "until": "2026-04-28T12:00:00Z",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["mode"] == "range"
        kwargs = repo.get_candles.await_args.kwargs
        assert kwargs["start"] == datetime(2026, 4, 28, 8, 0, 0, tzinfo=UTC)
        assert kwargs["end"] == datetime(2026, 4, 28, 12, 0, 0, tzinfo=UTC)
        assert kwargs["order"] == "asc"

    @pytest.mark.asyncio
    async def test_invalid_timeframe_returns_invalid_argument(self) -> None:
        """Unknown timeframe → invalid_argument with allowed list in details."""
        repo = self._build_repo_with_candles([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {"exchange": "kraken", "instrument": "BTC-USD", "timeframe": "30s"},
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        assert envelope["details"]["timeframe"] == "30s"
        assert "1m" in envelope["details"]["allowed_timeframes"]
        repo.get_candles.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_partial_range_returns_invalid_argument(self) -> None:
        """Only one of since/until set → invalid_argument."""
        repo = self._build_repo_with_candles([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "timeframe": "1h",
                "since": "2026-04-28T08:00:00Z",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_candles.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unix_integer_string_since_rejected(self) -> None:
        """Bare Unix-integer since → invalid_argument (non-ISO 8601)."""
        repo = self._build_repo_with_candles([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "timeframe": "1h",
                "since": "1745000000",
                "until": "1745020000",
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_candles.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_negative_limit_returns_invalid_argument(self) -> None:
        """Negative limit → invalid_argument."""
        repo = self._build_repo_with_candles([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "timeframe": "1h",
                "limit": -1,
            },
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_candles.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_limit_above_cap_is_clamped(self) -> None:
        """limit=5000 is clamped to _OHLCV_LIMIT_CAP=1000."""
        repo = self._build_repo_with_candles([])
        server = _build_server(repository=repo)
        await call_raw_tool(
            server,
            "get_ohlcv",
            {
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "timeframe": "1h",
                "limit": 5000,
            },
        )
        kwargs = repo.get_candles.await_args.kwargs
        assert kwargs["limit"] == 1000

    @pytest.mark.asyncio
    async def test_role_without_read_market_data_returns_permission_denied(self) -> None:
        """VIEWER without READ_MARKET_DATA → permission_denied envelope."""
        repo = self._build_repo_with_candles([])
        saved = ROLE_PERMISSIONS.get(UserRole.VIEWER)
        ROLE_PERMISSIONS[UserRole.VIEWER] = set()
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: _make_claims(role=UserRole.VIEWER),
        )
        try:
            result = await call_raw_tool(
                server,
                "get_ohlcv",
                {"exchange": "kraken", "instrument": "BTC-USD", "timeframe": "1h"},
            )
            envelope = _decode_envelope(result)
            assert envelope["success"] is False
            assert envelope["error_code"] == "permission_denied"
        finally:
            if saved is not None:
                ROLE_PERMISSIONS[UserRole.VIEWER] = saved

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository → service_unavailable envelope."""
        server = _build_server(repository=None)
        result = await call_raw_tool(
            server,
            "get_ohlcv",
            {"exchange": "kraken", "instrument": "BTC-USD", "timeframe": "1h"},
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "service_unavailable"


class TestListRecentSignalsTool:
    """Coverage for the ``list_recent_signals`` MCP tool."""

    @staticmethod
    def _build_repo_with_signals(
        rows: list[dict[str, Any]],
        accessible_wallets: list[str] | None = None,
    ) -> Any:
        repo = AsyncMock()
        repo.get_signals = AsyncMock(return_value=rows)
        if accessible_wallets is None:
            accessible_wallets = ["wallet-1"]
        repo.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[{"public_id": w} for w in accessible_wallets]
        )
        return repo

    @pytest.mark.asyncio
    async def test_happy_path_returns_signals_envelope(self) -> None:
        """Valid AI_DELEGATE call → signals list + count."""
        signal = _SIGNAL_ROW_FIXTURE.copy()
        repo = self._build_repo_with_signals([signal])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server, "list_recent_signals", {"since": "2026-04-28T00:00:00Z"}
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["count"] == 1
        assert envelope["details"]["signals"][0]["public_id"] == signal["public_id"]

    @pytest.mark.asyncio
    async def test_serialised_datetime_fields_are_iso_strings(self) -> None:
        """Datetimes surface as ISO-8601 strings."""
        signal = _SIGNAL_ROW_FIXTURE.copy()
        repo = self._build_repo_with_signals([signal])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server, "list_recent_signals", {"since": "2026-04-28T00:00:00Z"}
        )
        envelope = _decode_envelope(result)
        sig = envelope["details"]["signals"][0]
        assert isinstance(sig["fired_at"], str)
        assert "T" in sig["fired_at"]
        assert isinstance(sig["timestamp"], str)
        assert "T" in sig["timestamp"]

    @pytest.mark.asyncio
    async def test_missing_since_returns_invalid_argument(self) -> None:
        """Empty since → invalid_argument (since is REQUIRED)."""
        repo = self._build_repo_with_signals([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_recent_signals", {"since": ""})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_signals.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_non_iso_since_returns_invalid_argument(self) -> None:
        """Unparseable since → invalid_argument."""
        repo = self._build_repo_with_signals([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_recent_signals", {"since": "yesterday"})
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_signals.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_negative_limit_returns_invalid_argument(self) -> None:
        """Negative limit → invalid_argument."""
        repo = self._build_repo_with_signals([])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "list_recent_signals",
            {"since": "2026-04-28T00:00:00Z", "limit": -5},
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "invalid_argument"
        repo.get_signals.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_wallet_outside_scope_returns_anti_enumeration(self) -> None:
        """Inaccessible wallet → signal_not_found (anti-enumeration)."""
        repo = self._build_repo_with_signals([], accessible_wallets=["wallet-1"])
        server = _build_server(repository=repo)
        result = await call_raw_tool(
            server,
            "list_recent_signals",
            {"since": "2026-04-28T00:00:00Z", "wallet_public_id": "wallet-99"},
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "signal_not_found"
        repo.get_signals.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_ai_researcher_without_read_signals_returns_permission_denied(self) -> None:
        """AI researcher cannot read recent trading signals.

        Given: An AI researcher whose role lacks ``READ_SIGNALS``,
        When: The recent-signals tool is dispatched,
        Then: It returns ``permission_denied`` before querying the repository.
        """
        repo = self._build_repo_with_signals([])
        server = _build_server(
            repository=repo,
            claims=_make_claims(role=UserRole.AI_RESEARCHER),
        )
        result = await call_raw_tool(
            server, "list_recent_signals", {"since": "2026-04-28T00:00:00Z"}
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "permission_denied"
        repo.get_signals.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_pre_lifespan_repository_returns_service_unavailable(self) -> None:
        """Pre-lifespan repository → service_unavailable envelope."""
        server = _build_server(repository=None)
        result = await call_raw_tool(
            server, "list_recent_signals", {"since": "2026-04-28T00:00:00Z"}
        )
        envelope = _decode_envelope(result)
        assert envelope["success"] is False
        assert envelope["error_code"] == "service_unavailable"

    @pytest.mark.asyncio
    async def test_admin_with_no_wallet_passes_none_filter(self) -> None:
        """ADMIN with no wallet hint → repo gets ``wallet_public_ids=None``."""
        repo = AsyncMock()
        repo.get_signals = AsyncMock(return_value=[])
        admin_claims = _make_claims(role=UserRole.ADMIN, user_public_id="admin-1")
        server = MCPServer("test")
        register_mcp_tools(
            server,
            repository_getter=lambda: repo,
            caps_enforcer_getter=lambda: None,
            claims_getter=lambda: admin_claims,
        )
        await call_raw_tool(server, "list_recent_signals", {"since": "2026-04-28T00:00:00Z"})
        kwargs = repo.get_signals.await_args.kwargs
        assert kwargs["wallet_public_ids"] is None
        assert kwargs["limit"] == 50

    @pytest.mark.asyncio
    async def test_limit_above_cap_is_clamped(self) -> None:
        """limit=500 is clamped to _LIST_SIGNALS_LIMIT_CAP=200."""
        repo = self._build_repo_with_signals([])
        server = _build_server(repository=repo)
        await call_raw_tool(
            server,
            "list_recent_signals",
            {"since": "2026-04-28T00:00:00Z", "limit": 500},
        )
        kwargs = repo.get_signals.await_args.kwargs
        assert kwargs["limit"] == 200


class TestParseIso8601UtcHelper:
    """Direct unit coverage for the ``_parse_iso8601_utc`` helper."""

    def test_z_suffix_parses_as_utc(self) -> None:
        """``"...Z"`` is normalised to ``+00:00`` before parsing."""
        parsed = _parse_iso8601_utc("2026-04-28T10:00:00Z")
        assert parsed == datetime(2026, 4, 28, 10, 0, 0, tzinfo=UTC)

    def test_explicit_offset_preserved(self) -> None:
        """``"+00:00"`` round-trips losslessly."""
        parsed = _parse_iso8601_utc("2026-04-28T10:00:00+00:00")
        assert parsed == datetime(2026, 4, 28, 10, 0, 0, tzinfo=UTC)

    def test_garbage_raises_value_error(self) -> None:
        """Unparseable input raises ``ValueError``."""
        with pytest.raises(ValueError):
            _parse_iso8601_utc("yesterday")


class TestListPositionsDelegateScopeRealRepository:
    """M5 consensus test: real-SQLite delegate wallet scoping + provenance."""

    @pytest.mark.asyncio
    async def test_delegate_sees_only_granted_wallet_with_provenance(self, tmp_path: Path) -> None:
        """The delegate's grants gate real projection rows end to end.

        Given: a REAL repository where the trader's projection writer
            persisted rows for two wallets, and the AI_DELEGATE's
            operator holds a scope grant on only one of them,
        When: the list_positions MCP tool runs against that repository,
        Then: only the granted wallet's position is serialized with the stale
            candle close, evidence time, recomputed unrealized PnL and watermark.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'mcp_scope.db'}")
        await repo.create_all()
        now = datetime.now(UTC)
        async with repo.session() as s:
            sym = Symbol(
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                timestamp=now,
                session_id="s1",
                sequence_id=1,
            )
            s.add(sym)
            await s.commit()
            await s.refresh(sym)
        _, inst_pid = await repo.ensure_instrument(
            symbol_public_id=sym.public_id,
            exchange="kraken",
            session_id="s1",
            sequence_id=2,
            timestamp=now,
        )
        granted_wallet = "00000000-0000-7000-8000-00000000aaa1"
        hidden_wallet = "00000000-0000-7000-8000-00000000aaa2"
        async with repo.session() as s:
            s.add(
                Wallet(
                    public_id=granted_wallet,
                    label="granted",
                    is_paper=True,
                    timestamp=now,
                    session_id="s1",
                    sequence_id=3,
                )
            )
            s.add(
                Wallet(
                    public_id=hidden_wallet,
                    label="hidden",
                    is_paper=True,
                    timestamp=now,
                    session_id="s1",
                    sequence_id=4,
                )
            )
            s.add(
                WalletOperatorScopeGrant(
                    operator_public_id="op-1",
                    wallet_public_id=granted_wallet,
                    granted_by_user_public_id="user-1",
                    scope_kind="instrument",
                    instrument_public_id=inst_pid,
                    timestamp=now,
                    session_id="s1",
                    sequence_id=5,
                )
            )
            await s.commit()
        for wallet, qty, unrealized in (
            (granted_wallet, 1.5, None),
            (hidden_wallet, 9.0, 250.0),
        ):
            await repo.upsert_position_projection(
                {
                    "instrument_public_id": inst_pid,
                    "mode": "paper",
                    "wallet_public_id": wallet,
                    "quantity": qty,
                    "average_price": 50000.0,
                    "unrealized_pnl": unrealized,
                    "realized_pnl": 10.0,
                    "mark_price": 50100.0,
                    "marked_at": now,
                    "source_venue_event_id": 42,
                    "session_id": "00000000-0000-7000-8000-0000000000aa",
                    "sequence_id": 6,
                    "bus_time": now,
                }
            )
        candle_close_at = now - timedelta(seconds=301)
        await repo.upsert_candles(
            [
                {
                    "instrument_public_id": inst_pid,
                    "timestamp": now,
                    "open_at": candle_close_at - timedelta(minutes=1),
                    "timeframe": "1m",
                    "open": 50200.0,
                    "high": 50200.0,
                    "low": 50200.0,
                    "close": 50200.0,
                    "volume": 1.0,
                    "vwap": None,
                    "trades": None,
                    "source": "calculated",
                    "complete": True,
                    "session_id": "s1",
                    "sequence_id": 7,
                }
            ]
        )
        server = _build_server(repository=repo)
        result = await call_raw_tool(server, "list_positions", {})
        envelope = _decode_envelope(result)
        assert envelope["success"] is True
        assert envelope["details"]["count"] == 1
        position = envelope["details"]["positions"][0]
        assert position["wallet_public_id"] == granted_wallet
        assert position["quantity"] == 1.5
        assert position["unrealized_pnl"] == 300.0
        assert position["mark_price"] == 50200.0
        assert position["marked_at"] == candle_close_at.isoformat()
        assert position["mark_as_of"] == candle_close_at.isoformat()
        assert position["mark_stale"] is True
        assert position["source_venue_event_id"] == 42
