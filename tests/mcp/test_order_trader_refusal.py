"""Refuse MCP manual orders and previews when the local trader refuses them until a restart."""

import json
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

import snapper.application.trade.execution_products as product_policy
import snapper.mcp.tools as mcp_tools
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.process_manager.launcher import TRADER_COORDINATOR_PROCESS
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.services.settings import SettingsService
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.command_request import parse_shard_key
from snapper.auth.domain.roles import UserRole
from snapper.auth.tokens import VerifyOutcome
from snapper.core.json_types import JsonObject
from snapper.core.partitioning import ShardOwnership
from snapper.data.repository import Repository
from snapper.mcp.server import build_mcp_app
from snapper.mcp.tools import _ManualOrderInput
from snapper.mcp.tools import _preview_paper_order
from snapper.mcp.tools import bind_mcp_process_factory_getter
from tests.application.engine import test_manual_fill_owner as engine_fixtures
from tests.application.engine.test_named_order_refusal import ALL_ORDERS
from tests.application.engine.test_named_order_refusal import REFUSALS
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_manual_order_capability import _accounting_repository
from tests.mcp.test_order_preview import _NO_LIMITS
from tests.mcp.test_order_preview import _ORDER
from tests.mcp.test_order_preview import _charge
from tests.mcp.test_order_preview import _pricing
from tests.mcp.test_order_preview import _written
from tests.mcp.test_tools import _build_server
from tests.mcp.test_tools import _decode_envelope
from tests.mcp.test_tools import _make_claims

coordinator = engine_fixtures.coordinator
_TEST_TOKEN = "dummy.value.used.by.tests.only"


_IDEMPOTENCY_READ_CALLS = {
    "session",
    "session().__aenter__",
    "session().__aenter__().execute",
    "session().__aenter__().execute().first",
    "session().__aexit__",
}


def _arm_idempotency_lookup(repo: AsyncMock, *, exists: bool) -> AsyncMock:
    """Stub ``repo.session()`` so the stored-key lookup finds a foreign plan or nothing."""
    session = AsyncMock()
    plan = Mock(
        public_id="plan-of-key",
        created_by_user_id="another-user",
        status="pending",
        last_error=None,
        params={},
    )
    session.execute.return_value = Mock(first=Mock(return_value=plan if exists else None))
    cm = AsyncMock()
    cm.__aenter__.return_value = session
    cm.__aexit__.return_value = None
    repo.session.return_value = cm
    return session


@pytest.fixture
def repo(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Provide a paper wallet and tradable BTC-USD instrument without trading limits."""
    monkeypatch.setattr(mcp_tools, "is_tradeable", lambda _symbol, _exchange: True)
    monkeypatch.setattr(product_policy, "native_to_kraken_asset_class", lambda _: "currency")
    _charge(monkeypatch, 0.008)
    repository = _accounting_repository("paper")
    repository.get_user_trading_caps.return_value = _NO_LIMITS
    repository.count_user_open_commands.return_value = 3
    repository.get_user_recent_submits.return_value = []
    repository.insert_execution_plan.return_value = (1, "plan-1")
    repository.insert_trade_command.return_value = (1, "command-1")
    _arm_idempotency_lookup(repository, exists=False)
    return repository


def _paper_shard_key() -> str:
    """Compute the shard key of the fixture paper order."""
    return compute_shard_key(
        instrument="BTC-USD",
        exchange="paper",
        mode="paper",
        wallet_public_id="wallet-1",
        strategy_tag=None,
    )


def _arm_paper_refusal(
    coord: TraderCoordinator,
    scope: str,
    *,
    workers_started: bool = True,
) -> str:
    """Put the trader into one of its three refusal states for the paper order fixture."""
    if workers_started:
        coord._lifetime.workers = [MagicMock()]
    shard = _paper_shard_key()
    if scope == "global":
        coord._recovery_certification_failed = True
    elif scope == "fill":
        coord._unowned_fill_scopes.add(("paper", "BTC-USD"))
    else:
        parsed = parse_shard_key(shard)
        assert parsed is not None
        coord._failed_recovery_shard_prefixes.add(parsed[:4])
    return shard


def _launcher(coord: TraderCoordinator) -> ProcessLauncherService:
    """Build a launcher hosting ``coord`` as the running in-process trader."""
    launcher = ProcessLauncherService(MagicMock(server_api_only=False))
    launcher.started_processes[TRADER_COORDINATOR_PROCESS] = coord
    return launcher


def _make_settings_service() -> Mock:
    """Build a SettingsService mock with AI integration enabled."""
    svc = Mock(spec=SettingsService)
    svc.ai_integration_enabled.return_value = True
    return svc


def _extract_mcp_envelope(response_text: str) -> JsonObject:
    """Parse the first SSE JSON-RPC tool-call envelope from a Streamable HTTP reply."""
    data_line = next(line for line in response_text.splitlines() if line.startswith("data: "))
    payload: dict[str, Any] = json.loads(data_line.removeprefix("data: "))
    text: str = payload["result"]["content"][0]["text"]
    return cast(JsonObject, json.loads(text))


@pytest.mark.parametrize(("scope", "cause"), REFUSALS)
async def test_submit_and_preview_refuse_immediately_for_all_causes(
    repo: AsyncMock,
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
    cause: str,
) -> None:
    """Refuse both MCP manual order submission and preview with the exact trader cause.

    Given: An MCP server bound to a launcher whose trader refuses this shard.
    When: A caller invokes ``preview_order`` and ``submit_manual_order``.
    Then: Both return identical ``trader_refusing_orders`` envelopes matching the trader
        cause and perform zero repository writes.
    """
    coord, _publisher = coordinator
    _arm_paper_refusal(coord, scope)
    enforcer = TradingCapsEnforcer(cast(Repository, repo), cast(USDConverter, _pricing()))
    server = _build_server(repo, enforcer, _make_claims(role=UserRole.OPERATOR))
    bind_mcp_process_factory_getter(server, lambda: _launcher(coord))

    preview = _decode_envelope(await call_raw_tool(server, "preview_order", {"order": _ORDER}))
    submit = _decode_envelope(
        await call_raw_tool(
            server,
            "submit_manual_order",
            {**_ORDER, "idempotency_key": f"refused-{scope}"},
        )
    )

    expected_details: JsonObject = {
        "exchange": "paper",
        "instrument": "BTC-USD",
        "reason": cause,
    }
    assert preview == submit
    assert preview["success"] is False
    assert preview["error_code"] == "trader_refusing_orders"
    assert preview["message"] == cause
    assert preview["details"] == expected_details
    assert [name for name in _written(repo) if name not in _IDEMPOTENCY_READ_CALLS] == []
    repo.session.assert_called_once()


async def test_submit_manual_order_answers_key_reused_when_key_exists_under_refusal(
    repo: AsyncMock,
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Answer ``idempotency_key_reused`` on a retried MCP order whose key exists under refusal.

    Given: An MCP server whose local trader refuses orders and a repository
        holding another user's current execution plan for the idempotency key.
    When: A caller invokes ``submit_manual_order`` with that key and ``preview_order``.
    Then: Submission returns the ``idempotency_key_reused`` envelope without
        any detail of the stored plan, writes nothing, and preview still
        returns ``trader_refusing_orders``.
    """
    coord, _publisher = coordinator
    _arm_paper_refusal(coord, "global")
    session = _arm_idempotency_lookup(repo, exists=True)
    enforcer = TradingCapsEnforcer(cast(Repository, repo), cast(USDConverter, _pricing()))
    server = _build_server(repo, enforcer, _make_claims(role=UserRole.OPERATOR))
    bind_mcp_process_factory_getter(server, lambda: _launcher(coord))

    answer = _decode_envelope(
        await call_raw_tool(
            server,
            "submit_manual_order",
            {**_ORDER, "idempotency_key": "existing-key-1"},
        )
    )

    assert answer["success"] is False
    assert answer["error_code"] == "idempotency_key_reused"
    assert answer["details"] == {"outcome": "unknown", "payload_matches": None, "send_again": False}
    assert "plan-of-key" not in json.dumps(answer)
    assert session.execute.await_count == 2
    assert [name for name in _written(repo) if name not in _IDEMPOTENCY_READ_CALLS] == []

    preview = _decode_envelope(await call_raw_tool(server, "preview_order", {"order": _ORDER}))
    assert preview["error_code"] == "trader_refusing_orders"
    assert session.execute.await_count == 2


async def test_mcp_order_allowed_when_local_refusal_does_not_apply(
    repo: AsyncMock,
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Allow orders when recovery is incomplete, shard is foreign, or launcher is absent.

    Given: An MCP server with (a) no bound getter, (b) getter returning None,
        (c) getter returning a non-launcher mock, (d) trader before workers start,
        and (e) refusing trader that does not own the order's shard; plus direct
        ``_preview_paper_order`` without an ``mcp_server`` and an earlier refusal
        returned by ``_prepare_manual_order``.
    When: Orders are previewed and submitted.
    Then: Admission proceeds cleanly in every non-refusal case and preserves earlier
        refusal envelopes unchanged.
    """
    claims = _make_claims(role=UserRole.OPERATOR)
    enforcer = TradingCapsEnforcer(cast(Repository, repo), cast(USDConverter, _pricing()))

    direct_input = _ManualOrderInput(
        exchange="paper",
        instrument="BTC-USD",
        instrument_public_id="inst-1",
        side="buy",
        order_type="limit",
        quantity=2.0,
        wallet_public_id="wallet-1",
        idempotency_key="",
        price=150.0,
        stop_price=None,
        operator_public_id=None,
        ai_review_public_id=None,
        leverage=None,
        post_only=False,
        reduce_only=False,
    )
    direct_preview = _decode_envelope(
        await _preview_paper_order(cast(Repository, repo), enforcer, claims, direct_input)
    )
    assert direct_preview["success"] is True

    coord, _publisher = coordinator
    shard = _arm_paper_refusal(coord, "global", workers_started=False)
    owner_id = 0 if ShardOwnership(instance_id=0, instance_count=2).owns(shard) else 1
    foreign_id = 1 - owner_id

    for idx, factory_value in enumerate([None, MagicMock(), _launcher(coord)]):
        server = _build_server(repo, enforcer, claims)
        if idx > 0 or factory_value is None:
            bind_mcp_process_factory_getter(
                server, lambda fv=factory_value: cast(ProcessLauncherService | None, fv)
            )
        submit = cast(
            JsonObject,
            await call_raw_tool(
                server,
                "submit_manual_order",
                {**_ORDER, "idempotency_key": f"allowed-{idx}"},
            ),
        )
        assert submit["plan_public_id"] == "plan-1"

    unbound_server = _build_server(repo, enforcer, claims)
    unbound_preview = _decode_envelope(
        await call_raw_tool(unbound_server, "preview_order", {"order": _ORDER})
    )
    assert unbound_preview["success"] is True

    coord._lifetime.workers = [MagicMock()]
    coord._ownership = ShardOwnership(instance_id=foreign_id, instance_count=2)
    foreign_server = _build_server(repo, enforcer, claims)
    bind_mcp_process_factory_getter(foreign_server, lambda: _launcher(coord))
    foreign_preview = _decode_envelope(
        await call_raw_tool(foreign_server, "preview_order", {"order": _ORDER})
    )
    assert foreign_preview["success"] is True

    coord._ownership = ShardOwnership(instance_id=owner_id, instance_count=2)
    repo.get_instrument_public_id_by_symbol.return_value = "other-inst"
    mismatch = _decode_envelope(
        await call_raw_tool(
            foreign_server,
            "submit_manual_order",
            {**_ORDER, "idempotency_key": "mismatch-before-trader"},
        )
    )
    assert mismatch["error_code"] == "instrument_identity_mismatch"


def test_build_mcp_app_wires_process_factory_getter_lazily(
    repo: AsyncMock,
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Read ``downstream.state.process_factory_getter`` lazily on HTTP MCP tool calls.

    Given: A Streamable HTTP MCP sub-app built by :func:`build_mcp_app`.
    When: ``preview_order`` is called before ``process_factory_getter`` is attached, and
        then ``preview_order`` and ``submit_manual_order`` are called after attaching a
        launcher whose local trader refuses all orders.
    Then: The first call succeeds, and the subsequent calls return
        ``trader_refusing_orders`` without writing to the repository.
    """
    coord, _publisher = coordinator
    _arm_paper_refusal(coord, "global")
    enforcer = TradingCapsEnforcer(cast(Repository, repo), cast(USDConverter, _pricing()))
    app = build_mcp_app(
        settings_service_getter=_make_settings_service,
        repository_getter=lambda: cast(Repository, repo),
        caps_enforcer_getter=lambda: enforcer,
    )
    claims = _make_claims(role=UserRole.OPERATOR)

    def _call_http(client: TestClient, name: str, arguments: JsonObject) -> JsonObject:
        response = client.post(
            "/",
            headers={
                "Accept": "application/json, text/event-stream",
                "Authorization": f"Bearer {_TEST_TOKEN}",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
        )
        assert response.status_code == 200
        return _extract_mcp_envelope(response.text)

    with patch("snapper.mcp.server.get_token_manager") as mock_get:
        token_manager = Mock()
        token_manager.verify_token_with_reason = AsyncMock(
            return_value=VerifyOutcome(claims=claims, rejection_reason=None)
        )
        mock_get.return_value = token_manager
        with TestClient(app) as client:
            before = _call_http(client, "preview_order", {"order": _ORDER})
            assert before["success"] is True

            app.state.process_factory_getter = lambda: _launcher(coord)
            refused_preview = _call_http(client, "preview_order", {"order": _ORDER})
            refused_submit = _call_http(
                client,
                "submit_manual_order",
                {**_ORDER, "idempotency_key": "http-refused-1"},
            )

    assert refused_preview == refused_submit
    assert refused_preview["success"] is False
    assert refused_preview["error_code"] == "trader_refusing_orders"
    assert refused_preview["message"] == ALL_ORDERS
    assert [name for name in _written(repo) if name not in _IDEMPOTENCY_READ_CALLS] == []
    repo.session.assert_called_once()


async def test_mcp_submit_allows_live_cash_spot_sell_and_refuses_controls(
    monkeypatch: pytest.MonkeyPatch,
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Allow a live Kraken Spot cash sell through MCP while refusing non-qualifying orders.

    Given: An MCP server whose local trader has global recovery certification failed,
        wired to an active live Kraken wallet.
    When: A caller invokes ``submit_manual_order`` for a ``BTC-USD`` cash sell and for
        refused controls (``EUR-USD`` cash sell, ``BTC-USD`` buy, and margin sell).
    Then: The ``BTC-USD`` cash sell proceeds past trader refusal, while every control
        returns ``trader_refusing_orders`` without writing an execution plan or command.
    """
    monkeypatch.setattr(mcp_tools, "is_tradeable", lambda _symbol, _exchange: True)
    monkeypatch.setattr(product_policy, "native_to_kraken_asset_class", lambda _: "currency")
    live_repo = _accounting_repository("kraken")
    live_repo.get_user_trading_caps.return_value = _NO_LIMITS
    live_repo.count_user_open_commands.return_value = 3
    live_repo.get_user_recent_submits.return_value = []
    live_repo.insert_execution_plan.return_value = (1, "plan-live-sell")
    live_repo.insert_trade_command.return_value = (1, "command-live-sell")
    _arm_idempotency_lookup(live_repo, exists=False)

    coord, _publisher = coordinator
    coord._lifetime.workers = [MagicMock()]
    coord._recovery_certification_failed = True
    guard_cm = AsyncMock()
    guard_cm.__aenter__.return_value = MagicMock()
    guard_cm.__aexit__.return_value = None
    enforcer = MagicMock(spec=TradingCapsEnforcer)
    enforcer.guard.return_value = guard_cm
    server = _build_server(live_repo, enforcer, _make_claims(role=UserRole.OPERATOR))
    bind_mcp_process_factory_getter(server, lambda: _launcher(coord))

    base_live: JsonObject = {
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "instrument_public_id": "inst-1",
        "side": "sell",
        "order_type": "limit",
        "quantity": 0.5,
        "price": 50000.0,
        "wallet_public_id": "wallet-1",
    }

    for idx, control in enumerate(
        [
            {**base_live, "instrument": "EUR-USD"},
            {**base_live, "side": "buy"},
            {**base_live, "leverage": 2, "reduce_only": True},
        ]
    ):
        refused = _decode_envelope(
            await call_raw_tool(
                server,
                "submit_manual_order",
                {**control, "idempotency_key": f"live-refused-{idx}"},
            )
        )
        assert refused["success"] is False
        assert refused["error_code"] == "trader_refusing_orders"
        assert refused["message"] == ALL_ORDERS

    enforcer.guard.assert_not_called()
    live_repo.insert_execution_plan.assert_not_awaited()
    live_repo.insert_trade_command.assert_not_awaited()

    admitted = cast(
        JsonObject,
        await call_raw_tool(
            server,
            "submit_manual_order",
            {**base_live, "idempotency_key": "live-cash-sell-ok"},
        ),
    )
    assert admitted["plan_public_id"] == "plan-live-sell"
    enforcer.guard.assert_called_once()
    live_repo.insert_execution_plan.assert_awaited_once()
    live_repo.insert_trade_command.assert_awaited_once()
