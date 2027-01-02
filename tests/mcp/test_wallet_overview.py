"""Tests for the read-only MCP tool that shows how a wallet stands."""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import NamedTuple
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import TextContent
from sqlalchemy import update

from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import WalletCredential
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioPnlAnchorRow
from snapper.data.repository_types import PortfolioPnlSampleRow
from snapper.data.repository_types import PositionProjectionUpsertRow
from snapper.data.repository_types import VenueAccountAttemptRow
from snapper.mcp.oauth.scopes import INITIAL_OAUTH_SCOPE_CEILING
from snapper.mcp.oauth.scopes import SNAPPER_ACCOUNT_READ
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import SNAPPER_RESEARCH_WRITE
from snapper.mcp.oauth.scopes import SNAPPER_REVIEW_WRITE
from snapper.mcp.oauth.scopes import TOOL_OAUTH_SCOPES
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.tools import register_mcp_tools
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_halt import halt_order
from tests.helpers.live_loss import holdings_document
from tests.helpers.live_loss import loss_anchor
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import loss_sample
from tests.mcp.raw_dispatch import call_raw_tool

_TOOL = "get_wallet_overview"
_START = datetime(2026, 12, 1, 12, tzinfo=UTC)
_READ_ACCOUNT = (SNAPPER_READ, SNAPPER_ACCOUNT_READ)


class _World(NamedTuple):
    """A live wallet, a paper wallet, a foreign wallet and one instrument."""

    repo: SQLAlchemyRepository
    operator: str
    live: str
    paper: str
    foreign: str
    instrument: str


def _uuid() -> str:
    """Return a new UUID7 as text."""
    return str(uuid7())


def _grant(operator: str, wallet: str, instrument: str) -> WalletOperatorScopeGrant:
    """Let an operator use one instrument on one wallet."""
    return WalletOperatorScopeGrant(
        operator_public_id=operator,
        wallet_public_id=wallet,
        granted_by_user_public_id=_uuid(),
        scope_kind="instrument",
        instrument_public_id=instrument,
        underlying_public_id=None,
        timestamp=_START,
        session_id=_uuid(),
        sequence_id=1,
    )


def _setting(key: str, value: str) -> Setting:
    """Build one stored setting."""
    return Setting(
        key=key,
        value=value,
        category="risk",
        is_encrypted=False,
        timestamp=_START,
        session_id=_uuid(),
        sequence_id=1,
    )


def _command(client_id: str, wallet: str, minute: int, **facts: str) -> TradeCommand:
    """Build one stored order command of the given minute."""
    row = halt_order(client_id)
    row.wallet_public_id = wallet
    row.created_at = _START + timedelta(minutes=minute)
    row.status = facts.get("status", "rejected")
    row.command_type = facts.get("command_type", row.command_type)
    row.last_error = client_id
    return row


@pytest.fixture
async def world(tmp_path: Path) -> _World:
    """Seed the wallets, the grants of one operator and one instrument."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'overview.db').as_posix()}")
    await repo.create_all()
    wallets = [
        (await repo.create_wallet(label, None, label == "Paper", _uuid(), 1, _START))["public_id"]
        for label in ("Live", "Paper", "Foreign")
    ]
    seeded = _World(repo, _uuid(), *wallets, instrument=_uuid())
    symbol = _uuid()
    async with repo.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=symbol,
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    created_at=_START,
                    timestamp=_START,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
                Instrument(
                    public_id=seeded.instrument,
                    symbol_public_id=symbol,
                    exchange="kraken",
                    source_exchange=None,
                    requires_ai_review=False,
                    timestamp=_START,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
                _grant(seeded.operator, seeded.live, seeded.instrument),
                _grant(seeded.operator, seeded.paper, seeded.instrument),
                WalletCredential(
                    wallet_public_id=seeded.live,
                    exchange="kraken",
                    credential_type="api_key_secret",
                    encrypted_payload="SECRET-TEXT",
                    timestamp=_START,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
            ]
        )
        await session.commit()
    return seeded


def _claims(
    world: _World, scopes: tuple[str, ...] = _READ_ACCOUNT, role: UserRole = UserRole.OPERATOR
) -> TokenClaims:
    """Build a login of the operator with the permissions of OAuth scopes."""
    now = int(datetime.now(UTC).timestamp())
    user = _uuid()
    return TokenClaims(
        sub=user,
        username="assistant",
        role=role,
        permissions=sorted(item.value for item in permissions_for_oauth_scopes(scopes)),
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        exp=now + 3600,
        iat=now,
        jti="jti",
        sid="sid",
        user_public_id=user,
        operator_public_ids=[world.operator],
    )


async def _call(repo: Repository | None, claims: TokenClaims, wallet: str) -> JsonObject:
    """Call the tool the way a client does and read the envelope."""
    server: MCPServer[None] = MCPServer("overview-test")
    register_mcp_tools(
        server,
        repository_getter=lambda: repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: claims,
    )
    result = await call_raw_tool(server, _TOOL, {"wallet_public_id": wallet})
    assert isinstance(result, CallToolResult)
    content = result.content[0]
    assert isinstance(content, TextContent)
    return cast(JsonObject, json.loads(content.text))


async def _overview(world: _World, wallet: str) -> JsonObject:
    """Return the overview that the assistant gets for one wallet."""
    envelope = await _call(world.repo, _claims(world), wallet)
    assert envelope["success"] is True, envelope
    return cast(JsonObject, envelope["details"])


async def test_wallet_without_records_has_no_invented_numbers(world: _World) -> None:
    """Nothing recorded is shown as missing and never as zero.

    Given: A paper wallet without positions, records and settings.
    When: The assistant asks for its overview.
    Then: Missing parts are null or empty, and the mode is unknown.
    """
    details = await _overview(world, world.paper)

    assert details["wallet"] == {"public_id": world.paper, "label": "Paper", "is_paper": True}
    assert details["pnl"] is None
    assert details["positions"] == []
    assert details["accounts"] == []
    assert details["kraken_exposure"] is None
    assert details["loss_budget"] is None
    assert details["last_refused_orders"] == []
    assert details["live_trading"] == {
        "mode": "unknown",
        "stop": {
            "state": "released",
            "reason": "Initial state",
            "since": "2020-01-01T00:00:00+00:00",
        },
        "limits_eur": {"one_order": None, "wallet_exposure": None, "wallet_loss": "50"},
    }


@pytest.mark.parametrize(
    ("mode", "latched", "cap", "expected"),
    [
        ("halted", True, "25", ("halted", "active", "25")),
        ("enabled", False, "nonsense", ("enabled", "released", None)),
        ("Enabled", False, "0", ("unknown", "released", None)),
    ],
)
async def test_mode_stop_and_limits_are_the_stored_ones(
    world: _World, mode: str, latched: bool, cap: str, expected: tuple[str, str, str | None]
) -> None:
    """The mode, the stop and the limits come from where live orders read them.

    Given: A stored mode, a stored stop and a limit that may be unusable.
    When: The assistant asks for the overview.
    Then: Valid values are shown, and an unusable one is unknown or null.
    """
    async with world.repo.session() as session:
        session.add_all(
            [
                _setting("live_trading_mode", mode),
                _setting(LIVE_MAX_ORDER_NOTIONAL_EUR, cap),
                _setting(LIVE_WALLET_MAX_EXPOSURE_EUR, "100"),
            ]
        )
        await session.execute(
            update(LiveHaltLatch).values(
                state="latched" if latched else "released",
                reason="Checked by hand",
                actor="private-actor",
                episode_id=_uuid() if latched else None,
                latched_at=_START if latched else None,
                timestamp=_START + timedelta(hours=1),
            )
        )
        await session.commit()

    details = await _overview(world, world.live)

    trading = cast(JsonObject, details["live_trading"])
    shown_mode, state, one_order = expected
    since = _START if latched else _START + timedelta(hours=1)
    assert trading == {
        "mode": shown_mode,
        "stop": {"state": state, "reason": "Checked by hand", "since": since.isoformat()},
        "limits_eur": {"one_order": one_order, "wallet_exposure": "100", "wallet_loss": "50"},
    }
    assert "private-actor" not in json.dumps(details)


async def test_unreadable_stop_is_not_shown_as_released(world: _World) -> None:
    """A stop state that can't be read is unknown.

    Given: A database whose stop state is broken.
    When: The assistant asks for the overview.
    Then: The rest arrives, and the state of the stop is unknown.
    """
    with patch(
        "snapper.mcp.wallet_overview.read_live_halt",
        AsyncMock(side_effect=LiveHaltStateError("two open versions")),
    ):
        details = await _overview(world, world.live)

    trading = cast(JsonObject, details["live_trading"])
    assert trading["stop"] == {"state": "unknown", "reason": None, "since": None}


async def test_live_kraken_wallet_shows_its_loss_budget_and_what_it_holds(world: _World) -> None:
    """The loss budget and the value held come from the stored readings.

    Given: A sealed budget, a newer reading with a priced and an unpriced coin,
        and one deposit that nobody confirmed.
    When: The assistant asks for the overview.
    Then: Euros are not exposure, the coin without a price is named, the code
        that blocks new orders is there, and the account ID is not.
    """
    first = loss_sample(world.live, "100", age=60)
    newest = loss_sample(world.live, "90")
    evidence = holdings_document(EUR="60", BTC="30", ETH="5")
    cast(JsonObject, cast(JsonObject, evidence["holdings"])["ETH"])["value_eur"] = None
    newest.evidence = evidence
    async with world.repo.session() as session:
        session.add_all([first, loss_anchor(first), newest, loss_funding(world.live)])
        await session.commit()

    details = await _overview(world, world.live)

    assert details["kraken_exposure"] == {
        "held_eur": "30",
        "assets_without_price": ["ETH"],
        "measured_at": newest.requested_at.isoformat(),
        "may_have_position_or_order": False,
    }
    budget = cast(JsonObject, details["loss_budget"])
    assert budget["limit_eur"] == "50"
    assert budget["budget_open"] is True
    assert budget["unconfirmed_deposits_or_withdrawals"] == 1
    assert budget["blocks_new_exposure_because"] == "live_loss_funding_unconfirmed"
    assert ACCOUNT_A not in json.dumps(details)


async def test_live_wallet_without_a_budget_says_that_orders_are_blocked(world: _World) -> None:
    """A live wallet that was never measured is blocked and has no exposure value.

    Given: A live Kraken wallet without any reading.
    When: The assistant asks for the overview.
    Then: The missing budget is the reason that blocks, and exposure is null.
    """
    details = await _overview(world, world.live)

    assert details["kraken_exposure"] is None
    assert details["loss_budget"] == {
        "limit_eur": "50",
        "loss_eur": None,
        "budget_open": False,
        "blocks_new_exposure_because": "live_loss_anchor_missing",
        "unconfirmed_deposits_or_withdrawals": 0,
    }


async def test_only_open_positions_of_the_wallet_are_listed(world: _World) -> None:
    """Closed positions and positions of other wallets stay out.

    Given: An open position on the live wallet, a closed one on the paper wallet
        and an open one on a foreign wallet.
    When: The assistant asks for both of its wallets.
    Then: The live wallet has its one position, and the paper wallet has none.
    """
    for wallet, mode, quantity in (
        (world.live, "live", 2.0),
        (world.paper, "paper", 0.0),
        (world.foreign, "live", 7.0),
    ):
        await world.repo.upsert_position_projection(
            PositionProjectionUpsertRow(
                instrument_public_id=world.instrument,
                mode=mode,
                wallet_public_id=wallet,
                quantity=quantity,
                average_price=100.0,
                unrealized_pnl=10.0,
                realized_pnl=3.0,
                mark_price=105.0,
                marked_at=_START,
                source_venue_event_id=None,
                session_id=_uuid(),
                sequence_id=1,
                bus_time=_START,
            )
        )

    positions = cast(list[JsonObject], (await _overview(world, world.live))["positions"])

    assert [(row["instrument"], row["quantity"]) for row in positions] == [("BTC-USD", 2.0)]
    assert positions[0]["average_price"] == 100.0
    assert positions[0]["realized_pnl"] == 3.0
    assert (await _overview(world, world.paper))["positions"] == []


async def test_margin_comes_from_what_the_exchange_reported(world: _World) -> None:
    """Balances with their margin part and positions of the exchange are shown.

    Given: One complete reading of the futures account, and one of the spot
        account that failed.
    When: The assistant asks for the overview.
    Then: The first has numbers, and the second is not authoritative and null.
    """
    now = datetime.now(UTC)
    balances = [{"currency": "USD", "total": 100.0, "free": 80.0, "used": 20.0}]
    position = {
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "size": 1.0,
        "entry_price": 100.0,
        "mark_price": 101.0,
        "unrealized_pnl": 1.0,
        "unrealized_funding": 0.0,
        "timestamp": now.isoformat(),
    }
    for exchange, seen in (("kraken_futures", True), ("kraken", False)):
        await world.repo.record_venue_account_snapshot(
            VenueAccountAttemptRow(
                wallet_public_id=world.live,
                exchange=exchange,
                mode="live",
                balance_status="observed" if seen else "error",
                position_status="observed" if seen else "error",
                valuation_status="native_only",
                balances_json=json.dumps(balances) if seen else None,
                open_positions_json=json.dumps([position]) if seen else None,
                balance_observed_at=now if seen else None,
                position_observed_at=now if seen else None,
                authoritative_until=now + timedelta(minutes=5) if seen else None,
                error=None if seen else "timeout",
                session_id=_uuid(),
                sequence_id=1,
                bus_time=now,
            )
        )

    accounts = cast(list[JsonObject], (await _overview(world, world.live))["accounts"])

    by_exchange = {row["exchange"]: row for row in accounts}
    futures, spot = by_exchange["kraken_futures"], by_exchange["kraken"]
    assert futures["is_authoritative"] is True
    assert futures["balances"] == [
        {"currency": "USD", "total": 100.0, "free": 80.0, "used_as_margin_or_reserved": 20.0}
    ]
    assert cast(list[JsonObject], futures["open_positions"])[0]["symbol"] == "PF_XBTUSD"
    assert spot["is_authoritative"] is False
    assert spot["balances"] is None
    assert spot["open_positions"] is None


async def test_refused_orders_are_the_newest_ten_with_their_reason(world: _World) -> None:
    """Only refused orders of this wallet are listed, newest first.

    Given: Twelve refused orders, an accepted one, a refused cancel, and a refused
        order of a foreign wallet.
    When: The assistant asks for the overview.
    Then: It gets the ten newest refused orders of the wallet with their reasons.
    """
    async with world.repo.session() as session:
        session.add_all(
            [
                *(_command(f"reason-{n}", world.live, n) for n in range(12)),
                _command("accepted", world.live, 20, status="accepted"),
                _command("cancel", world.live, 21, command_type="cancel"),
                _command("foreign", world.foreign, 22),
            ]
        )
        await session.commit()

    refused = cast(list[JsonObject], (await _overview(world, world.live))["last_refused_orders"])

    assert [row["reason"] for row in refused] == [f"reason-{n}" for n in range(11, 1, -1)]
    assert refused[0]["instrument"] == "BTC-USD"
    assert refused[0]["side"] == "sell"
    assert refused[0]["created_at"] == (_START + timedelta(minutes=11)).isoformat()


def _anchor(world: _World) -> PortfolioPnlAnchorRow:
    """Build the start of the P&L record of the live wallet."""
    return {
        "public_id": _uuid(),
        "session_id": _uuid(),
        "sequence_id": 1,
        "timestamp": _START,
        "wallet_public_id": world.live,
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": _START,
        "point_kind": "anchor",
        "epoch_public_id": _uuid(),
        "calc_version": "test",
        "valuation_status": "complete",
        "realized_pnl": 0.0,
        "fee_pnl": 0.0,
        "accrual_pnl": 0.0,
        "unrealized_pnl": 0.0,
        "external_flow_adjustment": 0.0,
        "cash_usd": None,
        "position_value_usd": None,
        "drawdown": None,
        "mark_source": None,
        "mark_time": None,
        "watermarks_json": None,
        "opening_basket_json": None,
        "contributions_json": None,
    }


def _sample(anchor: PortfolioPnlAnchorRow, *, complete: bool) -> PortfolioPnlSampleRow:
    """Build one stored P&L sample, complete or without the value of the positions."""
    return {
        "public_id": _uuid(),
        "session_id": _uuid(),
        "sequence_id": 2,
        "timestamp": _START,
        "wallet_public_id": anchor["wallet_public_id"],
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": _START + timedelta(hours=1),
        "point_kind": "sample",
        "epoch_public_id": anchor["epoch_public_id"],
        "calc_version": "test",
        "valuation_status": "complete" if complete else "incomplete",
        "realized_pnl": 10.0,
        "fee_pnl": -2.0,
        "accrual_pnl": -1.0,
        "external_flow_adjustment": 0.0,
        "unrealized_pnl": 5.0 if complete else None,
        "cash_usd": 50.0 if complete else None,
        "position_value_usd": 40.0 if complete else None,
        "drawdown": 0.1 if complete else None,
        "mark_source": None,
        "mark_time": None,
        "audit_json": "{}" if complete else json.dumps({"reason_codes": ["mark_missing"]}),
        "watermarks_json": "{}",
    }


@pytest.mark.parametrize(
    ("complete", "net", "reasons"), [(True, 12.0, []), (False, None, ["mark_missing"])]
)
async def test_pnl_has_a_total_only_when_every_part_is_known(
    world: _World, complete: bool, net: float | None, reasons: list[str]
) -> None:
    """The total is missing when the value of the positions is missing.

    Given: A complete P&L record, or one without the value of the positions.
    When: The assistant asks for the overview.
    Then: The total is the sum of all parts, or null with the reason.
    """
    anchor = _anchor(world)
    with (
        patch.object(world.repo, "get_portfolio_pnl_anchor", AsyncMock(return_value=anchor)),
        patch.object(
            world.repo,
            "get_latest_portfolio_pnl_sample",
            AsyncMock(return_value=_sample(anchor, complete=complete)),
        ) as latest,
    ):
        pnl = cast(JsonObject, (await _overview(world, world.live))["pnl"])

    assert latest.await_args is not None
    assert latest.await_args.args[0].epoch_public_id == anchor["epoch_public_id"]
    assert pnl["net"] == net
    assert pnl["incomplete_because"] == reasons
    assert pnl["fees"] == -2.0
    assert pnl["since"] == _START.isoformat()
    assert pnl["measured_at"] == (_START + timedelta(hours=1)).isoformat()


async def test_pnl_cannot_hide_omitted_keeper_fills(world: _World) -> None:
    """A stored complete sample does not certify the missing keeper accounting.

    Given: A complete stored sample with spot equity and incomplete keeper coverage.
    When: The wallet overview is read.
    Then: It keeps the recorded components, names the gap, and withholds the total.
    """
    anchor = _anchor(world)
    sample = _sample(anchor, complete=True)
    with (
        patch.object(world.repo, "get_portfolio_pnl_anchor", AsyncMock(return_value=anchor)),
        patch.object(world.repo, "get_latest_portfolio_pnl_sample", AsyncMock(return_value=sample)),
        patch(
            "snapper.mcp.wallet_overview.first_keeper_pnl_gap",
            AsyncMock(return_value=sample["point_time"]),
        ),
        patch(
            "snapper.mcp.wallet_overview.read_closed_keeper_pnl",
            AsyncMock(return_value={"currency": "USD", "realized_price": "0.03"}),
        ),
    ):
        pnl = cast(JsonObject, (await _overview(world, world.live))["pnl"])

    assert pnl["status"] == "incomplete"
    assert pnl["incomplete_because"] == ["futures_keeper_accounting_missing"]
    assert pnl["net"] is None
    assert pnl["realized"] == 10.0
    assert pnl["fees"] == -2.0
    assert pnl["funding_and_interest"] == -1.0
    assert pnl["unrealized"] == 5.0
    assert pnl["cash"] == 50.0
    assert pnl["futures_keeper_closed_trading"] == {"currency": "USD", "realized_price": "0.03"}


async def test_pnl_is_missing_until_the_first_sample(world: _World) -> None:
    """A record that has started but has no sample yet shows no P&L.

    Given: The start of a P&L record without any sample.
    When: The assistant asks for the overview.
    Then: The P&L is null.
    """
    with patch.object(
        world.repo, "get_portfolio_pnl_anchor", AsyncMock(return_value=_anchor(world))
    ):
        assert (await _overview(world, world.live))["pnl"] is None


async def test_foreign_unknown_and_unreadable_wallets_get_the_same_answer(world: _World) -> None:
    """Nobody can find out through this tool whether a wallet exists.

    Given: A wallet of somebody else, an ID that nobody has, and a text.
    When: The assistant asks for each of them.
    Then: The three answers are the same.
    """
    claims = _claims(world)
    answers = [
        await _call(world.repo, claims, wallet) for wallet in (world.foreign, _uuid(), "my wallet")
    ]

    assert answers[0]["error_code"] == "wallet_not_found"
    assert answers[0] == answers[1] == answers[2]


async def test_administrator_sees_every_wallet(world: _World) -> None:
    """An administrator needs no grant, but an unknown wallet stays unknown.

    Given: A login that may act for every operator and holds no grant.
    When: It asks for a wallet of another operator and for an unknown one.
    Then: It gets the first, and the second is not found.
    """
    claims = _claims(world, role=UserRole.ADMIN).model_copy(
        update={
            "operator_public_ids": [],
            "permissions": [
                Permission.READ_ACCOUNT_STATE.value,
                Permission.IMPERSONATE_OPERATOR.value,
            ],
        }
    )

    assert (await _call(world.repo, claims, world.foreign))["success"] is True
    assert (await _call(world.repo, claims, _uuid()))["error_code"] == "wallet_not_found"


@pytest.mark.parametrize(
    "scopes",
    [
        (SNAPPER_READ,),
        (*_READ_ACCOUNT, SNAPPER_REVIEW_WRITE),
        (*_READ_ACCOUNT, SNAPPER_RESEARCH_WRITE),
    ],
)
async def test_login_without_account_scope_and_writing_agents_are_refused(
    world: _World, scopes: tuple[str, ...]
) -> None:
    """The account scope opens the tool, and an agent that writes never gets it.

    Given: A login with read access only, and agents that write reviews or views.
    When: They call the tool directly.
    Then: Each gets a refusal without any data.
    """
    envelope = await _call(world.repo, _claims(world, scopes, UserRole.ADMIN), world.live)

    assert envelope["error_code"] == "permission_denied"
    assert envelope["details"] == {}


async def test_assistant_of_the_owner_gets_the_overview(world: _World) -> None:
    """A web login with the account scope can ask, although its role can't.

    Given: A login of the role that web assistants have, with the account scope.
    When: It asks for the live wallet and for a wallet of somebody else.
    Then: It gets the first, and the second is not found.
    """
    claims = _claims(world, _READ_ACCOUNT, UserRole.AI_DELEGATE)

    assert TOOL_OAUTH_SCOPES[_TOOL] == frozenset(_READ_ACCOUNT) <= INITIAL_OAUTH_SCOPE_CEILING
    assert (await _call(world.repo, claims, world.live))["success"] is True
    assert (await _call(world.repo, claims, world.foreign))["error_code"] == "wallet_not_found"


async def test_overview_is_unavailable_before_startup(world: _World) -> None:
    """A call before the repository is ready gets a clear answer.

    Given: A server without a repository.
    When: The assistant calls the tool.
    Then: It is told to try again.
    """
    envelope = await _call(None, _claims(world), world.live)

    assert envelope["error_code"] == "service_unavailable"
