"""Read-only MCP tool that shows on one page how a wallet stands.

It puts together what the web app shows in several places: P&L, positions,
margin, the trading mode, the stop, the limits and the last refused orders. It
reads stored values only. It asks no exchange, changes nothing and leaves out
the account ID at the exchange.
"""

import json
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import ToolAnnotations
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.closed_pnl import read_closed_keeper_pnl
from snapper.application.portfolio.account_view import build_portfolio_account_state
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_loss_admin import LiveLossStatus
from snapper.application.trade.live_loss_admin import LossSampleStatus
from snapper.application.trade.live_loss_admin import wallet_loss_status
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.live_order_risk import LIVE_TRADING_MODES
from snapper.core.live_order_risk import LiveRiskSettingError
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.futures_target_keeper_store import first_keeper_pnl_gap
from snapper.data.live_loss_store import read_loss_limit
from snapper.data.live_wallet_store import live_kraken_wallet_ids
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import Repository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION
from snapper.data.repository_types import PositionRow
from snapper.data.repository_types import WalletRow
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output
from snapper.mcp.tool_catalog import is_mcp_tool_visible
from snapper.messaging.schemas.data import PortfolioAccountState

_TOOL_NAME = "get_wallet_overview"
_VALUATION_CURRENCY = "USD"
_REFUSALS = 10
"""How many refused orders the overview shows."""


@dataclass(frozen=True, slots=True)
class _Scope:
    """The wallet of one call and the time that all its reads share."""

    repo: Repository
    wallet: WalletRow
    now: datetime

    @property
    def wallet_id(self) -> str:
        """Return the public ID of the wallet."""
        return self.wallet["public_id"]


async def _find_wallet(
    repo: Repository, claims: TokenClaims, wallet_public_id: str, now: datetime
) -> WalletRow | None:
    """Look the wallet up among those that this login may see.

    Args:
        repo: Repository of the call.
        claims: Claims of the caller.
        wallet_public_id: ID sent by the client.
        now: Time of the call.

    Returns:
        The wallet, or ``None`` for an unknown, an unreadable and a foreign ID.
    """
    try:
        wanted = str(UUID(wallet_public_id))
    except ValueError:
        return None
    if has_effective_permission(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
        Permission.IMPERSONATE_OPERATOR,
    ):
        wallets = await repo.list_active_wallets(now)
    else:
        wallets = await repo.list_accessible_wallets_for_operators(
            list(claims.operator_public_ids), as_of=None
        )
    return next((wallet for wallet in wallets if wallet["public_id"] == wanted), None)


def _time(value: datetime | None) -> str | None:
    """Write a time as ISO 8601, or ``None`` when there is none."""
    return None if value is None else value.isoformat()


async def _pnl(scope: _Scope) -> JsonObject | None:
    """Read the newest stored P&L sample of the wallet.

    Args:
        scope: Wallet and time of the call.

    Returns:
        The parts of the P&L in USD since its recording started, or ``None``
        when nothing was recorded. Only live wallets are recorded.
    """
    anchor = await scope.repo.get_portfolio_pnl_anchor(
        scope.wallet_id, "live", _VALUATION_CURRENCY, None
    )
    if anchor is None:
        return None
    sample = await scope.repo.get_latest_portfolio_pnl_sample(
        PortfolioPnlSampleQuery(
            wallet_public_id=scope.wallet_id,
            mode="live",
            valuation_ccy=_VALUATION_CURRENCY,
            epoch_public_id=anchor["epoch_public_id"],
            calc_version=PNL_SAMPLE_CALC_VERSION,
        )
    )
    if sample is None:
        return None
    recorded = (sample["realized_pnl"], sample["fee_pnl"], sample["accrual_pnl"])
    keeper_pnl_missing = (
        await first_keeper_pnl_gap(
            scope.repo, scope.wallet_id, anchor["point_time"], sample["point_time"], scope.now
        )
        is not None
    )
    reasons = json.loads(sample["audit_json"]).get("reason_codes", [])
    if keeper_pnl_missing:
        reasons.append("futures_keeper_accounting_missing")
    unrealized = sample["unrealized_pnl"]
    keeper_closed = (
        await read_closed_keeper_pnl(
            scope.repo, scope.wallet_id, anchor["point_time"], sample["point_time"], scope.now
        )
        if keeper_pnl_missing
        else None
    )
    result: JsonObject = {
        "currency": _VALUATION_CURRENCY,
        "since": _time(anchor["point_time"]),
        "measured_at": _time(sample["point_time"]),
        "status": "incomplete" if keeper_pnl_missing else sample["valuation_status"],
        "incomplete_because": reasons,
        "net": (
            None if keeper_pnl_missing or unrealized is None else math.fsum((*recorded, unrealized))
        ),
        "realized": sample["realized_pnl"],
        "fees": sample["fee_pnl"],
        "funding_and_interest": sample["accrual_pnl"],
        "unrealized": unrealized,
        "cash": sample["cash_usd"],
        "position_value": sample["position_value_usd"],
        "drawdown": sample["drawdown"],
    }
    if keeper_closed is not None:
        result["futures_keeper_closed_trading"] = keeper_closed
    return result


def _position(row: PositionRow) -> JsonObject:
    """Write one position as JSON."""
    return {
        "exchange": row["exchange"],
        "instrument": row["instrument"],
        "quantity": row["quantity"],
        "average_price": row["average_price"],
        "mark_price": row["mark_price"],
        "mark_as_of": _time(row.get("mark_as_of")),
        "mark_stale": row.get("mark_stale", False),
        "unrealized_pnl": row["unrealized_pnl"],
        "realized_pnl": row["realized_pnl"],
    }


async def _positions(scope: _Scope) -> list[JsonObject]:
    """Read the open positions of the wallet with their current marks."""
    rows = await scope.repo.get_positions(
        as_of=scope.now, wallet_public_ids=[scope.wallet_id], current_marks=True
    )
    return [_position(row) for row in rows if row["quantity"]]


def _account(state: PortfolioAccountState) -> JsonObject:
    """Write what one exchange reported about balances, margin and positions."""
    view = state.model_dump(
        mode="json",
        include={
            "exchange",
            "mode",
            "effective_status",
            "is_authoritative",
            "balance_observed_at",
            "position_observed_at",
        },
    )
    view["balances"] = (
        None
        if state.balances is None
        else [
            {
                "currency": entry.currency,
                "total": entry.total,
                "free": entry.free,
                "used_as_margin_or_reserved": entry.used,
            }
            for entry in state.balances
        ]
    )
    view["open_positions"] = (
        None
        if state.open_positions is None
        else [entry.model_dump(mode="json") for entry in state.open_positions]
    )
    return view


async def _accounts(scope: _Scope) -> list[JsonObject]:
    """Read the account states of the wallet, with the checks of the account tool."""
    contexts = await scope.repo.get_portfolio_reconciliation_read_contexts([scope.wallet_id])
    return [
        _account(
            build_portfolio_account_state(
                context["account_state"],
                scope.now,
                build_portfolio_reconciliation_view(context, scope.now),
                duplicate_active_rows=context["duplicate_active_rows"],
            )
        )
        for context in contexts
    ]


def _held_value(sample: LossSampleStatus | None) -> JsonObject | None:
    """Add up what the account held besides euros in one valid reading.

    Args:
        sample: Last valid reading, if there is one.

    Returns:
        The value in EUR and the assets without a price, which are not in it.
    """
    if sample is None:
        return None
    held = [item for item in sample.holdings if item.asset != SETTLEMENT_CURRENCY]
    return {
        "held_eur": str(
            sum((Decimal(item.value_eur) for item in held if item.value_eur), Decimal(0))
        ),
        "assets_without_price": [item.asset for item in held if item.value_eur is None],
        "measured_at": _time(sample.requested_at),
        "may_have_position_or_order": sample.exposure,
    }


def _loss_budget(status: LiveLossStatus) -> JsonObject:
    """Write how much of the loss budget is used and whether it blocks new orders."""
    return {
        "limit_eur": status.limit_eur,
        "loss_eur": status.loss_eur,
        "budget_open": status.anchor is not None,
        "blocks_new_exposure_because": status.exposure_block,
        "unconfirmed_deposits_or_withdrawals": len(status.pending_funding),
    }


async def _stop(session: AsyncSession) -> JsonObject:
    """Read the stop of live trading. An unreadable stop is never shown as released."""
    try:
        state = await read_live_halt(session)
    except LiveHaltStateError:
        return {"state": "unknown", "reason": None, "since": None}
    return {
        "state": "active" if state.latched else "released",
        "reason": state.reason,
        "since": _time(state.latched_at if state.latched else state.changed_at),
    }


async def _limit(scope: _Scope, key: str) -> str | None:
    """Read one limit in EUR, or ``None`` when it is missing or no valid number."""
    row = await scope.repo.get_setting_by_key(key, scope.now)
    if row is None:
        return None
    try:
        return str(parse_live_risk_setting(key, row["value"]))
    except LiveRiskSettingError:
        return None


async def _live_trading(scope: _Scope, session: AsyncSession) -> JsonObject:
    """Read the mode, the stop and the limits that count for every live wallet."""
    row = await scope.repo.get_setting_by_key(LIVE_TRADING_MODE, scope.now)
    mode = None if row is None else row["value"]
    return {
        "mode": mode if mode in LIVE_TRADING_MODES else "unknown",
        "stop": await _stop(session),
        "limits_eur": {
            "one_order": await _limit(scope, LIVE_MAX_ORDER_NOTIONAL_EUR),
            "wallet_exposure": await _limit(scope, LIVE_WALLET_MAX_EXPOSURE_EUR),
            "wallet_loss": str(await read_loss_limit(session)),
        },
    }


async def _refusals(session: AsyncSession, wallet_id: str) -> list[JsonObject]:
    """Read the newest refused orders of the wallet.

    A refused order never gets a row among the orders. Its command keeps the
    reason.

    Args:
        session: Session of the call.
        wallet_id: Public ID of the wallet.

    Returns:
        The refused orders with their reason, newest first.
    """
    rows = await session.scalars(
        select(TradeCommand)
        .where(
            TradeCommand.wallet_public_id == wallet_id,
            TradeCommand.status == TradeCommandStatusEnum.REJECTED,
            TradeCommand.command_type.in_(("create", "submit")),
            where_current_revision(TradeCommand.known_to),
        )
        .order_by(TradeCommand.created_at.desc(), TradeCommand.id.desc())
        .limit(_REFUSALS)
    )
    return [
        {
            "command_public_id": row.public_id,
            "created_at": _time(row.created_at),
            "exchange": row.exchange,
            "instrument": row.instrument,
            "side": row.side,
            "reason": row.last_error,
        }
        for row in rows
    ]


async def _overview(scope: _Scope) -> JsonObject:
    """Read every part of the overview for one wallet."""
    async with scope.repo.session() as session:
        live_trading = await _live_trading(scope, session)
        is_live_kraken = scope.wallet_id in await live_kraken_wallet_ids(session)
        loss = await wallet_loss_status(session, scope.wallet_id) if is_live_kraken else None
        refused = await _refusals(session, scope.wallet_id)
    return {
        "checked_at": _time(scope.now),
        "wallet": {
            "public_id": scope.wallet_id,
            "label": scope.wallet["label"],
            "is_paper": scope.wallet["is_paper"],
        },
        "pnl": await _pnl(scope),
        "positions": [*await _positions(scope)],
        "accounts": [*await _accounts(scope)],
        "kraken_exposure": None if loss is None else _held_value(loss.last_valid_sample),
        "loss_budget": None if loss is None else _loss_budget(loss),
        "live_trading": live_trading,
        "last_refused_orders": [*refused],
    }


def register_wallet_overview_tool(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
) -> None:
    """Register the read-only overview of a wallet.

    Args:
        mcp_server: Server that gets the tool.
        repository_getter: Returns the repository, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
    """

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
        )
    )
    async def get_wallet_overview(wallet_public_id: str) -> CallToolResult:
        """Show how one wallet stands: P&L, positions, margin, limits and refusals.

        Everything comes from stored values, and each part names its own time.
        A part that is ``null`` was not recorded for this wallet. It doesn't
        mean zero. The tool places no order and changes nothing.

        Args:
            wallet_public_id: ID of the wallet, as in ``list_positions``.

        Returns:
            Envelope with these ``details``:
            ``pnl``: newest record in USD since ``since``, live wallets only.
            ``net`` is the sum of the other parts. Costs are negative.
            With status ``incomplete``, ``net`` is unavailable and
            ``incomplete_because`` says why. If Futures keeper accounting is
            missing, the components still show the recorded partial result.
            ``futures_keeper_closed_trading`` separately sums the fully
            evidenced closed rounds in this epoch, with USD amounts as decimal
            text. It gives the price result and fees before funding and says if
            fees are estimated. It can cover only part of the keeper history.
            ``positions``: open positions from Snapper's own fills. P&L is in
            the currency of each instrument, so don't add them up.
            ``realized_pnl`` is cumulative for each ``(instrument, mode,
            wallet)`` projection across closed and open cycles (net of booked
            quote and applicable base execution fees and funding accruals;
            unpriced third-currency fees are excluded), not scoped to the
            current open cycle. With ``mark_stale`` the price is old and must
            not drive a decision.
            ``accounts``: what each exchange reported, with balances, margin and
            positions. Trust it only when ``is_authoritative`` is true.
            ``kraken_exposure``: value in EUR of everything a live Kraken wallet
            held besides euros. Margin positions and open orders are not in it.
            ``loss_budget``: loss and limit of a live Kraken wallet, and the
            code that blocks new orders now, if any.
            ``live_trading``: mode (``halted``, ``reduce_only``, ``enabled`` or
            ``unknown``), stop and limits. They count for live wallets only.
            ``last_refused_orders``: the 10 newest refused orders with their
            reason. A signal that was stopped before it became an order is not
            in this list.
            An unknown wallet and one that this login may not see both return
            ``wallet_not_found``.
        """
        claims = claims_getter()
        if not is_mcp_tool_visible(_TOOL_NAME, claims):
            return to_call_tool_result(
                success=False,
                error_code="permission_denied",
                message=f"This login may not use {_TOOL_NAME}.",
                details={},
            )
        repo = repository_getter()
        if repo is None:
            return to_call_tool_result(
                success=False,
                error_code="service_unavailable",
                message="The server is still starting. Try again in a moment.",
                details={},
            )
        now = datetime.now(UTC)
        wallet = await _find_wallet(repo, claims, wallet_public_id, now)
        if wallet is None:
            return to_call_tool_result(
                success=False,
                error_code="wallet_not_found",
                message="No wallet found for this ID.",
                details={},
            )
        return to_call_tool_result(
            success=True,
            error_code=None,
            message="Returned the overview of the wallet.",
            details=sanitize_output(await _overview(_Scope(repo, wallet, now))),
        )
