"""The preview of a paper order answers like a real order and leaves nothing behind."""

from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy import event

import snapper.application.trade.execution_products as product_policy
import snapper.mcp.preview_costs as preview_costs_module
import snapper.mcp.tools as mcp_tools
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import ReferencePrice
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.paper_fees import PaperFeeTerms
from snapper.mcp import tool_catalog
from snapper.messaging.infrastructure.publisher import MessagePublisher
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_manual_order_capability import _accounting_repository
from tests.mcp.test_tools import _build_server
from tests.mcp.test_tools import _decode_envelope
from tests.mcp.test_tools import _make_claims

_ORDER: JsonObject = {
    "exchange": "paper",
    "instrument": "BTC-USD",
    "instrument_public_id": "inst-1",
    "side": "buy",
    "order_type": "limit",
    "quantity": 2.0,
    "wallet_public_id": "wallet-1",
    "price": 150.0,
}
_NO_LIMITS: JsonObject = {
    "max_order_quantity_per_instrument": None,
    "max_open_orders": None,
    "max_daily_notional_usd": None,
    "max_cancels_per_minute": None,
}
_READS = frozenset(
    {
        "list_accessible_wallets_for_operators",
        "list_active_wallets",
        "list_active_wallet_credentials",
        "get_instrument_public_id_by_symbol",
        "resolve_source_instrument_public_id",
        "get_active_instrument_valuation_metadata",
        "get_user_trading_caps",
        "count_user_open_commands",
        "get_user_recent_submits",
    }
)


@pytest.fixture
def repo(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Provide a paper wallet and a tradable instrument, without any limit."""
    monkeypatch.setattr(mcp_tools, "is_tradeable", lambda _symbol, _exchange: True)
    monkeypatch.setattr(product_policy, "native_to_kraken_asset_class", lambda _: "currency")
    _charge(monkeypatch, 0.008)
    repository = _accounting_repository("paper")
    repository.get_user_trading_caps.return_value = _NO_LIMITS
    repository.count_user_open_commands.return_value = 3
    repository.get_user_recent_submits.return_value = []
    repository.insert_execution_plan.return_value = (1, "plan-1")
    repository.insert_trade_command.return_value = (1, "command-1")
    monkeypatch.setattr(mcp_tools, "load_stored_key_plan", AsyncMock(return_value=None))
    return repository


def _charge(
    monkeypatch: pytest.MonkeyPatch, rate: float, quotes: frozenset[str] = frozenset({"USD"})
) -> None:
    """Set the fee rate and the quote currencies that the catalog knows."""
    terms = AsyncMock(return_value=PaperFeeTerms(quotes, "kraken"))
    settings = MagicMock(paper_fee_rate=MagicMock(return_value=rate))
    monkeypatch.setattr(preview_costs_module, "paper_fee_terms", terms)
    monkeypatch.setattr(preview_costs_module, "get_bootstrap_settings", lambda: settings)


def _pricing(price: Exception | None = None) -> MagicMock:
    """Value every order at 300 USD with a market at 151 USD, or let the price fail."""
    market = ReferencePrice(Decimal(151), "USD", "kraken", datetime(2026, 12, 25, 8, tzinfo=UTC))
    return MagicMock(
        spec=USDConverter,
        to_usd=AsyncMock(return_value=Decimal("300"), side_effect=price),
        reference_price=AsyncMock(return_value=market, side_effect=price),
    )


async def _call(
    repo: AsyncMock,
    tool: str,
    arguments: JsonObject,
    *,
    price: Exception | None = None,
    claims: TokenClaims | None = None,
) -> JsonObject:
    """Call a tool of a server that has the real enforcer."""
    enforcer = TradingCapsEnforcer(cast(Repository, repo), _pricing(price))
    server = _build_server(repo, enforcer, claims or _make_claims(role=UserRole.OPERATOR))
    return _decode_envelope(await call_raw_tool(server, tool, arguments))


def _written(repo: AsyncMock) -> list[str]:
    """Name every call of the repository that isn't known to only read."""
    return [name for call in repo.mock_calls if (name := str(call[0])) not in _READS]


async def test_accepted_order_is_described_and_not_stored(repo: AsyncMock) -> None:
    """Tell what the order is worth and which wishes paper ignores.

    Given: An order within every limit that asks for a maker order.
    When: It is previewed.
    Then: It would be accepted, with its value, and nothing was written.
    """
    answer = await _call(repo, "preview_order", {"order": {**_ORDER, "post_only": True}})
    details = cast(JsonObject, answer["details"])

    assert answer["success"] is True
    assert details["would_be_accepted"] is True
    assert details["refusal"] is None
    assert details["value_usd"] == pytest.approx(300)
    assert details["ignored_flags"] == ["post_only"]
    assert details["exchange"] == "paper"
    assert _written(repo) == []


@pytest.mark.parametrize(
    ("change", "based_on", "amount"),
    [({}, 150.0, 2.4), ({"order_type": "market", "price": None}, 151.0, 2.416)],
)
async def test_preview_shows_the_market_price_and_the_fee(
    repo: AsyncMock, change: JsonObject, based_on: float, amount: float
) -> None:
    """Base the fee on the price at which the paper exchange would fill.

    Given: A market at 151 USD and a fee of 0.8 percent.
    When: An order for two units at 150 USD and one at the market are previewed.
    Then: Both show the market with its time and venue, and the fee of their own price.
    """
    answer = await _call(repo, "preview_order", {"order": {**_ORDER, **change}})
    details = cast(JsonObject, answer["details"])

    assert details["reference_price"] == {
        "price": 151.0,
        "currency": "USD",
        "exchange": "kraken",
        "observed_at": "2026-12-25T08:00:00+00:00",
    }
    assert details["market_price_missing"] is False
    assert details["estimated_fee"] == {
        "amount": pytest.approx(amount),
        "currency": "USD",
        "rate": 0.008,
        "price": based_on,
    }


async def test_a_market_order_without_a_price_has_no_fee(repo: AsyncMock) -> None:
    """Say nothing about costs that nobody can know.

    Given: A market without a current price, and no limit that needs one.
    When: A market order is previewed.
    Then: Its value, price and fee are unknown, and the answer says that it wouldn't fill.
    """
    order = {**_ORDER, "order_type": "market", "price": None}
    failure = PriceUnavailableError("price_stale", "source-inst-1")

    answer = await _call(repo, "preview_order", {"order": order}, price=failure)
    details = cast(JsonObject, answer["details"])

    assert details["would_be_accepted"] is True
    assert details["value_usd"] is None
    assert details["reference_price"] is None
    assert details["estimated_fee"] is None
    assert details["market_price_missing"] is True
    assert "cancelled without a fill" in str(answer["message"])


async def test_no_fee_and_an_unknown_fee_look_different(
    repo: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep zero apart from unknown.

    Given: Fees that are switched off, and then a symbol with two quote currencies.
    When: The same order is previewed.
    Then: The first fee is zero, the second is unknown.
    """
    _charge(monkeypatch, 0.0)
    free = await _call(repo, "preview_order", {"order": _ORDER})
    _charge(monkeypatch, 0.008, frozenset({"USD", "EUR"}))
    unknown = await _call(repo, "preview_order", {"order": _ORDER})

    assert cast(JsonObject, free["details"])["estimated_fee"] == {
        "amount": 0.0,
        "currency": None,
        "rate": 0.0,
        "price": 150.0,
    }
    assert cast(JsonObject, unknown["details"])["estimated_fee"] is None


@pytest.mark.parametrize(
    ("limits", "price", "refused_as"),
    [
        (
            {"max_order_quantity_per_instrument": {"source-inst-1": 1}},
            None,
            ("max_order_quantity_per_instrument", 2.0, 1.0),
        ),
        ({"max_open_orders": 3}, None, ("max_open_orders", 4.0, 3.0)),
        ({"max_daily_notional_usd": 299.0}, None, ("max_daily_notional_usd", 300.0, 299.0)),
        (
            {"max_daily_notional_usd": 299.0},
            PriceUnavailableError("source-inst-1", "no_price", "none"),
            ("price_unavailable", None, None),
        ),
    ],
)
async def test_limit_refuses_the_preview_like_the_real_order(
    repo: AsyncMock,
    limits: JsonObject,
    price: Exception | None,
    refused_as: tuple[str, float | None, float | None],
) -> None:
    """Give the same reason as a real order.

    Given: A limit that the order exceeds or that can't be checked.
    When: The order is previewed and then sent.
    Then: Both name the same limit, and neither stored anything.
    """
    repo.get_user_trading_caps.return_value = {**_NO_LIMITS, **limits}

    answer = await _call(repo, "preview_order", {"order": _ORDER}, price=price)
    sent = await _call(
        repo, "submit_manual_order", {**_ORDER, "idempotency_key": "real-order-1"}, price=price
    )

    sent_details = cast(JsonObject, sent["details"])
    assert (sent["success"], sent["error_code"]) == (False, refused_as[0])
    assert (sent_details["cap_type"], sent_details["attempted"], sent_details["limit"]) == (
        refused_as
    )
    assert sent_details["new_idempotency_key_required"] is False

    details = cast(JsonObject, answer["details"])
    refusal = cast(JsonObject, details["refusal"])
    assert answer["success"] is True
    assert details["would_be_accepted"] is False
    assert details["value_usd"] is None
    assert (refusal["code"], refusal["attempted"], refusal["limit"]) == refused_as
    assert _written(repo) == []


def _unknown_instrument(repo: AsyncMock) -> None:
    """Let the catalog know another instrument under this symbol."""
    repo.get_instrument_public_id_by_symbol.return_value = "inst-2"


def _live_wallet(repo: AsyncMock) -> None:
    """Turn the wallet into a live one."""
    wallet = {"public_id": "wallet-1", "is_paper": False}
    repo.list_accessible_wallets_for_operators.return_value = [wallet]
    repo.list_active_wallets.return_value = [wallet]


def _unmapped_source(repo: AsyncMock) -> None:
    """Take the proof away which market the paper instrument follows."""
    repo.resolve_source_instrument_public_id.return_value = {
        "valuation_public_id": "inst-1",
        "is_paper": True,
        "mapped": False,
    }


@pytest.mark.parametrize(
    ("prepare", "code"),
    [
        (_unknown_instrument, "instrument_identity_mismatch"),
        (_live_wallet, "mode_wallet_mismatch"),
        (_unmapped_source, "paper_source_identity_unavailable"),
    ],
)
async def test_order_that_fails_before_the_limits_gets_the_code_of_a_real_one(
    repo: AsyncMock, prepare: Callable[[AsyncMock], None], code: str
) -> None:
    """Share the checks before the limits with a real order.

    Given: A wrong instrument, a live wallet or an unproven source.
    When: The order is previewed and then sent.
    Then: Both return the same envelope, and nothing was written.
    """
    prepare(repo)

    preview = await _call(repo, "preview_order", {"order": _ORDER})
    real = await _call(repo, "submit_manual_order", {**_ORDER, "idempotency_key": "real-order-1"})

    assert preview == real
    assert preview["error_code"] == code
    assert _written(repo) == []


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"exchange": "kraken"}, "live_preview_unavailable"),
        ({"price": None}, "invalid_argument"),
        ({"wallet_public_id": "wallet-of-somebody-else"}, "wallet_not_found"),
        ({"wallet_public_id": "wallet-of-somebody-else", "exchange": "kraken"}, "wallet_not_found"),
    ],
)
async def test_preview_refuses_what_it_does_not_answer(
    repo: AsyncMock, change: JsonObject, code: str
) -> None:
    """Refuse live orders, broken terms and foreign wallets before the limits.

    Given: An order for a live exchange, without its price, or for a foreign wallet.
    When: It is previewed.
    Then: The answer is an error, and no limit was read.
    """
    answer = await _call(repo, "preview_order", {"order": {**_ORDER, **change}})

    assert (answer["success"], answer["error_code"]) == (False, code)
    repo.get_user_trading_caps.assert_not_awaited()
    assert _written(repo) == []


async def test_accepted_preview_means_an_accepted_order(repo: AsyncMock) -> None:
    """Keep the promise of the preview.

    Given: An order that uses up its limits exactly.
    When: It is previewed and then sent through the same enforcer.
    Then: Both accept it with the same value, and only the real one is stored.
    """
    repo.get_user_trading_caps.return_value = {
        "max_order_quantity_per_instrument": {"source-inst-1": 2},
        "max_open_orders": 4,
        "max_daily_notional_usd": 300.0,
        "max_cancels_per_minute": None,
    }
    enforcer = TradingCapsEnforcer(cast(Repository, repo), _pricing())
    server = _build_server(repo, enforcer, _make_claims(role=UserRole.OPERATOR))

    preview = _decode_envelope(await call_raw_tool(server, "preview_order", {"order": _ORDER}))
    assert _written(repo) == []
    await call_raw_tool(
        server, "submit_manual_order", {**_ORDER, "idempotency_key": "real-order-1"}
    )

    command = repo.insert_trade_command.await_args.args[0]
    assert preview["details"]["would_be_accepted"] is True
    assert preview["details"]["value_usd"] == command["submitted_notional_usd"]
    assert _written(repo) == ["insert_execution_plan", "insert_trade_command"]


@pytest.mark.parametrize(
    "change",
    [
        {"side": "BUY"},
        {"quantity": "2"},
        {"quantity": True},
        {"quantity": 0},
        {"price": "150"},
        {"leverage": 3.0},
        {"mode": "live"},
    ],
)
async def test_preview_takes_only_what_a_real_order_takes(
    repo: AsyncMock, change: JsonObject
) -> None:
    """Refuse input that a real order would refuse or that means nothing.

    Given: An unknown side, a number of the wrong type, a size of zero or an unknown field.
    When: The order is previewed.
    Then: The call is refused before anything is read.
    """
    with pytest.raises(ToolError, match="validation error"):
        await _call(repo, "preview_order", {"order": {**_ORDER, **change}})

    assert repo.mock_calls == []


async def test_login_that_only_reads_may_preview(repo: AsyncMock) -> None:
    """Don't ask for the right to trade, because the assistant doesn't have it.

    Given: A login that reads account data and can't create orders.
    When: It previews an order and then tries to send it.
    Then: The preview answers, and the real order is refused.
    """
    viewer = _make_claims(role=UserRole.VIEWER)

    answer = await _call(repo, "preview_order", {"order": _ORDER}, claims=viewer)
    sent = await _call(
        repo, "submit_manual_order", {**_ORDER, "idempotency_key": "real-1"}, claims=viewer
    )

    assert (sent["success"], sent["error_code"]) == (False, "permission_denied")
    assert Permission.CREATE_ORDERS.value in cast(str, sent["message"])

    assert cast(JsonObject, answer["details"])["would_be_accepted"] is True
    assert _written(repo) == []


@pytest.mark.parametrize("role", [UserRole.AI_DELEGATE, UserRole.AI_RESEARCHER])
async def test_agents_get_no_preview(
    repo: AsyncMock, monkeypatch: pytest.MonkeyPatch, role: UserRole
) -> None:
    """Keep the limits of an account away from agents that write.

    Given: An agent that writes reviews or market views and may even read account data.
    When: It asks for a preview.
    Then: The call is refused before anything is read.
    """
    held = get_effective_permissions(role, None, None) | {Permission.READ_ACCOUNT_STATE}
    monkeypatch.setattr(tool_catalog, "get_effective_permissions", lambda *_args: held)

    with pytest.raises(ToolError, match="may not use preview_order"):
        await _call(repo, "preview_order", {"order": _ORDER}, claims=_make_claims(role=role))

    assert repo.mock_calls == []


_ROW_IDS = {
    name: f"00000000-0000-7000-8000-{number:012d}"
    for number, name in enumerate(("symbol", "source", "paper", "wallet"), start=1)
}


async def _fill_catalog(repository: SQLAlchemyRepository, now: datetime) -> None:
    """Store a paper wallet and a paper instrument that follows Kraken at 151 USD."""
    stamp: dict[str, datetime | str | int] = {
        "timestamp": now,
        "session_id": "seed",
        "sequence_id": 1,
    }
    symbol_id = _ROW_IDS["symbol"]
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=symbol_id,
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                **stamp,
            )
        )
        session.add(
            Instrument(
                public_id=_ROW_IDS["source"], symbol_public_id=symbol_id, exchange="kraken", **stamp
            )
        )
        session.add(
            Instrument(
                public_id=_ROW_IDS["paper"],
                symbol_public_id=symbol_id,
                exchange="paper",
                source_exchange="kraken",
                **stamp,
            )
        )
        session.add(
            Candle(
                instrument_public_id=_ROW_IDS["source"],
                open_at=now,
                timeframe="1m",
                open=151.0,
                high=151.0,
                low=151.0,
                close=151.0,
                volume=1.0,
                vwap=151.0,
                trades=1,
                source="calculated",
                complete=False,
                **stamp,
            )
        )
        session.add(Wallet(public_id=_ROW_IDS["wallet"], label="paper", is_paper=True, **stamp))
        session.add(
            WalletCredential(
                wallet_public_id=_ROW_IDS["wallet"],
                exchange="paper",
                credential_type="api_key_secret",
                encrypted_payload="fixture",
                **stamp,
            )
        )
        session.add(
            WalletOperatorScopeGrant(
                operator_public_id="op-1",
                wallet_public_id=_ROW_IDS["wallet"],
                granted_by_user_public_id="user-1",
                scope_kind="instrument",
                instrument_public_id=_ROW_IDS["paper"],
                **stamp,
            )
        )
        await session.commit()


async def test_preview_only_reads_the_real_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prove with the database itself that a preview leaves no trace.

    Given: A real database with a paper wallet, an instrument and its price.
    When: A market order is previewed, with every statement recorded.
    Then: It is valued and charged, no statement writes, and nothing goes to the bus.
    """
    monkeypatch.setattr(mcp_tools, "is_tradeable", lambda _symbol, _exchange: True)
    monkeypatch.setattr(product_policy, "native_to_kraken_asset_class", lambda _: "currency")
    settings = MagicMock(paper_fee_rate=lambda venue: {"kraken": 0.008}[venue])
    monkeypatch.setattr(preview_costs_module, "get_bootstrap_settings", lambda: settings)
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'preview.db'}")
    statements: list[str] = []
    try:
        await repository.create_all()
        await _fill_catalog(repository, datetime.now(UTC))
        event.listen(
            repository.engine.sync_engine,
            "before_cursor_execute",
            lambda _connection, _cursor, statement, *_rest: statements.append(statement),
        )
        publisher = MagicMock(spec=MessagePublisher)
        enforcer = TradingCapsEnforcer(repository, USDConverter(repository))
        enforcer.set_msg_publisher(publisher)
        server = _build_server(repository, enforcer, _make_claims(role=UserRole.OPERATOR))
        order: JsonObject = {
            **_ORDER,
            "instrument_public_id": _ROW_IDS["paper"],
            "wallet_public_id": _ROW_IDS["wallet"],
            "order_type": "market",
            "price": None,
        }
        answer = _decode_envelope(await call_raw_tool(server, "preview_order", {"order": order}))
    finally:
        await repository.engine.dispose()

    details = cast(JsonObject, answer["details"])
    assert details["would_be_accepted"] is True
    assert details["value_usd"] == pytest.approx(302)
    assert cast(JsonObject, details["reference_price"])["exchange"] == "kraken"
    assert cast(JsonObject, details["estimated_fee"])["amount"] == pytest.approx(2.416)
    assert {statement.split()[0].upper() for statement in statements} == {"SELECT"}
    assert publisher.mock_calls == []


async def test_an_order_without_an_instrument_has_no_market_price(repo: AsyncMock) -> None:
    """Ask for no price when it is unknown what the order is about.

    Given: A submission without an instrument.
    When: Its market price is asked for.
    Then: There is none, and the price source isn't asked.
    """
    pricing = _pricing()
    submission = TradeCommandSubmission(
        user_public_id="user-1",
        operator_public_id=None,
        wallet_public_id="wallet-1",
        instrument_public_id=None,
        command_type="create",
        side="buy",
        order_type="market",
        quantity=Decimal(1),
        price=None,
        source_surface="mcp",
        idempotency_key=None,
        execution_exchange="paper",
    )

    enforcer = TradingCapsEnforcer(cast(Repository, repo), pricing)

    assert await enforcer.reference_price(submission) is None
    pricing.reference_price.assert_not_awaited()
