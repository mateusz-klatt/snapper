"""MCP tool registrations.

Thin wrappers over :class:`Repository` and the trade-command insertion
pipeline. Each tool reads authenticated :class:`TokenClaims` from the
caller-supplied ``claims_getter`` and enforces the same
role-to-permission matrix as REST routes, using the permission that
matches the action:

- ``READ_MARKET_DATA`` for ``list_instruments`` and ``get_ohlcv``.
- ``READ_ORDERS`` for ``list_orders``, ``get_order_status`` and the read-only
  ``list_futures_keeper_rounds``, which shares the wallet resolver of ``list_orders``.
- ``READ_POSITIONS`` for ``list_positions`` and ``get_position_cycle``.
- ``READ_ACCOUNT_STATE`` for ``list_venue_account_states``.
- ``READ_SYSTEM_STATUS`` for ``market_data_health``.
- ``READ_SIGNALS`` for ``list_recent_signals``, ``list_ai_reviews`` and
  ``get_ai_review_aftermath``.
- ``READ_MARKET_VIEWS`` for ``get_latest_research``, ``list_market_views``,
  ``get_market_view`` and ``list_research_rounds``.
- ``SUBMIT_MARKET_VIEW`` for ``submit_market_view`` and ``list_pending_research_rounds``.
- ``CREATE_ORDERS`` for ``submit_manual_order``.
- ``SUBMIT_AI_REVIEW_DECISION`` for ``submit_ai_review_decision`` and ``list_pending_ai_reviews``,
  projected through :func:`is_ai_review_decision_capable` so the call
  gate is the same predicate that decides tool visibility in
  :data:`MCP_TOOL_VISIBILITY_POLICY`.
- ``CANCEL_ORDERS`` for ``cancel_order``.

Write tools that create trade commands stamp ``source_surface="mcp"``
and use :meth:`TradingCapsEnforcer.guard` so per-user caps apply
identically to REST-initiated writes. Tools that reference a wallet also
re-check wallet scope against active grants on every call because JWT
claims are only a login-time snapshot.
"""

import datetime as dt
import functools
import json
from collections.abc import Callable
from collections.abc import Coroutine
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from typing import Any
from typing import cast
from uuid import uuid7
from weakref import WeakKeyDictionary

from fastapi import HTTPException
from loguru import logger
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.types import CallToolResult
from mcp.types import ToolAnnotations
from pydantic import Field
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError

from snapper.api.schemas.ai_research import SubmittedMarketView
from snapper.api.schemas.ai_review_aftermath import AiReviewAftermathResponse
from snapper.application.ai_review.citation import validate_ai_review_citation
from snapper.application.ai_review.service import ERROR_DECISION_ALREADY_RECORDED
from snapper.application.ai_review.service import ERROR_NOT_AUTHORIZED
from snapper.application.ai_review.service import ERROR_REVIEW_NOT_FOUND
from snapper.application.ai_review.service import get_ai_review_service
from snapper.application.engine.service import compute_shard_key
from snapper.application.plans.cancel_service import OAuthPlanCancelRequest
from snapper.application.plans.cancel_service import PlanAlreadyTerminalError
from snapper.application.plans.cancel_service import PlanCancelEmitError
from snapper.application.plans.cancel_service import PlanCancelIdempotencyKeyMismatchError
from snapper.application.plans.cancel_service import PlanCancelInProgressError
from snapper.application.plans.cancel_service import PlanConcurrentChangeError
from snapper.application.plans.cancel_service import PlanNotFoundError
from snapper.application.plans.cancel_service import PlansCancelService
from snapper.application.plans.cancel_service import PlanScopeError
from snapper.application.plans.manual_once import ManualOnceEvaluator
from snapper.application.portfolio.account_view import build_portfolio_account_state
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.caps_enforcer import pending_cap_exemption
from snapper.application.trade.execution_modifiers import ModifierRefusal
from snapper.application.trade.execution_modifiers import inert_flags
from snapper.application.trade.execution_modifiers import modifier_refusal
from snapper.application.trade.execution_venue import ExecutionVenueError
from snapper.application.trade.execution_venue import derive_manual_execution_mode
from snapper.application.trade.execution_venue import resolve_execution_venue
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.order_terms import ManualOrderTerms
from snapper.application.trade.order_terms import manual_order_execution_refusal
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.permissions import is_ai_review_decision_capable
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.scope_grant_service import get_scope_grant_service
from snapper.core.idempotency import IDEMPOTENCY_KEY_MAX_LENGTH
from snapper.core.idempotency import IdempotencyKey
from snapper.core.idempotency import validate_idempotency_key
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import RecoveryOrderTerms
from snapper.core.order_numbers import OrderLeverage
from snapper.core.order_numbers import PositiveOrderNumber
from snapper.core.types import TERMINAL_AI_REVIEW_STATUSES
from snapper.core.types import AiReviewDecisionEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import OrderStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.wallet_resolution import WalletAmbiguousError
from snapper.core.wallet_resolution import WalletUnresolvedError
from snapper.core.wallet_resolution import resolve_wallet_or_default
from snapper.data.execution_plan_conflicts import REQUEST_DIGEST_PARAM
from snapper.data.execution_plan_conflicts import is_execution_plan_idempotency_conflict
from snapper.data.execution_plan_conflicts import load_stored_key_plan
from snapper.data.repository import Repository
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import MarketViewInsertRow
from snapper.data.repository_types import MarketViewSourceInsertRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import PositionCycleRow
from snapper.data.repository_types import PositionRow
from snapper.data.repository_types import SignalRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.symbols.functions import is_tradeable
from snapper.mcp._tool_arguments import install_argument_reading
from snapper.mcp.auth import ensure_operator_in_claims
from snapper.mcp.auth import validate_user_instrument_scope
from snapper.mcp.auth import validate_user_wallet_scope
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.futures_keeper_rounds import register_futures_keeper_round_tool
from snapper.mcp.history_tools import register_history_tools
from snapper.mcp.history_tools import serialize_market_view
from snapper.mcp.manual_order_answers import cap_refusal_result
from snapper.mcp.manual_order_answers import early_refusal_result
from snapper.mcp.manual_order_answers import failed_plan_last_error
from snapper.mcp.manual_order_answers import first_request_may_have_sent_result
from snapper.mcp.manual_order_answers import outcome_unknown_result
from snapper.mcp.manual_order_answers import permission_refusal_result
from snapper.mcp.manual_order_answers import request_digest
from snapper.mcp.manual_order_answers import stored_key_result
from snapper.mcp.market_data_health import register_market_data_health_tools
from snapper.mcp.order_instruments import register_order_instrument_tools
from snapper.mcp.order_proposals import PaperOrderPreview
from snapper.mcp.order_proposals import register_order_proposal_tools
from snapper.mcp.output_sanitizer import sanitize_output
from snapper.mcp.pending_work import serialize_pending_ai_review
from snapper.mcp.pending_work import serialize_pending_research_round
from snapper.mcp.preview_costs import preview_costs
from snapper.mcp.tool_catalog import is_mcp_tool_visible
from snapper.mcp.wallet_overview import register_wallet_overview_tool
from snapper.messaging.infrastructure.publisher import SequenceTracker

_MCP_SOURCE_SURFACE = "mcp"
_MCP_TOOL_STREAM = "rest.mcp"
"""Named SEQUENCE STREAM for MCP manual-order provenance rows.

This is a sequence-stream NAME (like the strategies' consult stream),
never a ``session_id`` value: ``session_id`` columns are UUID-typed in
Postgres, so writing this literal there fails with an asyncpg
DataError (2026-07-10 prod incident — SQLite-backed tests were blind
to the type violation). Rows stamp ``tracker.session_id`` (UUID7) and
advance ``tracker.next_sequence(_MCP_TOOL_STREAM)``.
"""

_PLAN_INSERT_FAILED_DETAIL = "Failed to create order"
_ORDER_STATUS_VALUES: frozenset[str] = frozenset(member.value for member in OrderStatusEnum)
_MANUAL_ORDER_EVALUATOR = ManualOnceEvaluator()

_PREVIEW_TOOL = "preview_order"
_REVIEW_AFTERMATH_NOT_FOUND_MESSAGE = (
    "No terminal review with that id was found in the caller's scope."
)


@dataclass(frozen=True)
class _ManualOrderInput:
    """Input bundle for :func:`_prepare_manual_order`.

    Extracted to keep the helper signature under the project's
    13-parameter cap after adding ``ai_review_public_id`` for the
    AI-mediated manual-order flow. All fields mirror the matching
    MCP ``submit_manual_order`` tool parameters one-to-one.
    """

    exchange: str
    instrument: str
    instrument_public_id: str
    side: str
    order_type: str
    quantity: float
    wallet_public_id: str | None
    idempotency_key: str
    price: float | None
    stop_price: float | None
    operator_public_id: str | None
    ai_review_public_id: str | None
    leverage: int | None
    post_only: bool
    reduce_only: bool


@dataclass(frozen=True)
class _PreparedManualOrder:
    """Precomputed context for the MCP manual-order tool.

    ``leverage``, ``reduce_only`` and ``post_only`` are all carried,
    because all three are real ``trade_commands`` columns written by
    :func:`_build_manual_order_command_row` and read back by the
    executor. ``post_only`` earned its column in migration 0051: it had
    previously travelled only as execution-plan metadata, so nothing
    downstream could act on it and a caller asking for maker-only
    placement silently got an order that could take.

    ``inert_flags`` is computed once at preparation time, where both the
    request and the resolved execution venue are in scope, and carried
    so the accepted envelope can name what the venue will not act on.

    ``request_digest`` identifies the request behind the plan, so a later
    request with the same idempotency key can be told apart from a retry.
    """

    repo: Repository
    enforcer: TradingCapsEnforcer
    submission: TradeCommandSubmission
    plan_row: ExecutionPlanInsertRow
    exchange: str
    instrument: str
    mode: ExecutionModeEnum
    side: str
    order_type: str
    quantity: float
    price: float | None
    stop_price: float | None
    leverage: int | None
    reduce_only: bool
    post_only: bool
    created_at: datetime
    bus_time: dt.datetime
    wallet_public_id: str
    operator_public_id: str | None
    user_public_id: str
    shard_key: str
    client_order_id: str
    tracker: SequenceTracker
    inert_flags: tuple[str, ...]
    request_digest: str


class _IdempotencyKeyTakenError(Exception):
    """The plan insert lost the idempotency key to a plan that already holds it."""


class _CommandOutcomeUnknownError(Exception):
    """The command insert failed without proof that no command was stored."""

    def __init__(self, plan_public_id: str) -> None:
        """Keep the public ID of the plan whose command may exist."""
        super().__init__(plan_public_id)
        self.plan_public_id = plan_public_id


@dataclass
class _ManualOrderAttempt:
    """What one manual-order request stored before its command insert ended."""

    plan_public_id: str | None = None


def _require_permission(claims: TokenClaims, permission: Permission) -> None:
    """Raise :class:`PermissionError` if the caller lacks ``permission``.

    Tools call this before performing the action. Effective permissions
    intersect the role ceiling with the token's actual grant, matching
    :func:`require_permission` on REST routes.

    Args:
        claims: Verified :class:`TokenClaims` of the MCP caller.
        permission: Required permission for the tool action.

    Raises:
        PermissionError: when the caller's effective token scope does
            not include the required permission. Caught by MCPServer and
            returned to the MCP client as a tool-error response.
    """
    effective_permissions = get_effective_permissions(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
    )
    if permission not in effective_permissions:
        raise PermissionError(
            f"Tool requires permission '{permission.value}' which is not "
            f"granted to this '{claims.role.value}' token."
        )


def _get_repository_or_raise(repository_getter: Callable[[], Repository | None]) -> Repository:
    """Return the initialized repository singleton or raise a stable error."""
    repo = repository_getter()
    if repo is None:
        raise RuntimeError(
            "Repository not yet initialized; MCP tool dispatched before lifespan startup."
        )
    return repo


_LIST_ORDERS_LIMIT_CAP = 200
_LIST_SIGNALS_LIMIT_CAP = 200
_OHLCV_LIMIT_CAP = 1000
_VALID_OHLCV_TIMEFRAMES: frozenset[str] = frozenset({"1m", "5m", "15m", "1h", "4h", "1d"})
_MARKET_VIEW_INSERT_ERROR_CODES: dict[str, str] = {
    "market view requires at least one source": "invalid_market_view",
    "market view rationale must not exceed 2048 UTF-8 bytes": "invalid_market_view",
    "market view requires a pending AI-research round": "research_round_not_pending",
}


def _parse_iso8601_utc(value: str) -> datetime:
    """Parse an ISO-8601 UTC timestamp string into a timezone-aware datetime.

    Accepts canonical UTC suffixes (``"Z"`` or ``"+00:00"``) as the
    Snapper backend's existing public-OSS bridge emits. Bare Unix
    integers (e.g. ``"1745000000"``) are rejected — callers must
    supply ISO-8601 explicitly so the wire contract stays stable.

    Args:
        value: Caller-supplied timestamp string. The empty string is
            rejected to keep the malformed-input branch consistent
            with the broader envelope semantics.

    Returns:
        Timezone-aware :class:`datetime` parsed from ``value``.

    Raises:
        ValueError: if ``value`` cannot be parsed as ISO-8601 (caught
            by the calling tool wrapper and surfaced as
            ``invalid_argument``).
    """
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _envelope_for_permission_check(
    claims: TokenClaims, permission: Permission
) -> CallToolResult | None:
    """Envelope wrapper for the permission check.

    Returns the structured ``permission_denied`` envelope when the
    caller's effective token scope does not include ``permission``;
    ``None`` when the check passes and the caller proceeds with the
    tool body.
    :func:`_require_permission` is the raising-path helper used by the
    original tools (``list_instruments``, ``submit_manual_order``,
    ``submit_ai_review_decision``); envelope-first tools wrap the
    check here at their entry point so clients receive the canonical
    envelope.
    """
    effective_permissions = get_effective_permissions(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
    )
    if permission not in effective_permissions:
        return to_call_tool_result(
            success=False,
            error_code="permission_denied",
            message=(
                f"Tool requires permission '{permission.value}' which is not "
                f"granted to this '{claims.role.value}' token."
            ),
            details={},
        )
    return None


def _envelope_for_repository(
    repository_getter: Callable[[], Repository | None],
) -> Repository | CallToolResult:
    """Envelope wrapper for the repository getter.

    Returns the :class:`Repository` singleton on success, or a
    structured ``service_unavailable`` envelope when the lifespan has
    not yet initialised the repository — clients receive a
    well-formed envelope instead of a raw MCPServer tool error.
    """
    repo = repository_getter()
    if repo is None:
        return to_call_tool_result(
            success=False,
            error_code="service_unavailable",
            message=(
                "Repository not yet initialized; MCP tool dispatched before lifespan startup."
            ),
            details={},
        )
    return repo


def _serialize_order_row(row: OrderRow) -> dict[str, Any]:
    """JSON-serialise an :class:`OrderRow` for MCP envelope details.

    ``datetime`` columns are emitted as ISO-8601 strings so the JSON
    envelope stays stable across transports. The TypedDict carries
    ``timestamp`` / ``created_at`` / ``updated_at`` natively as
    :class:`datetime`; downstream :func:`json.dumps` would crash
    without this conversion.
    """
    return {
        "public_id": row["public_id"],
        "client_order_id": row["client_order_id"],
        "exchange_order_id": row["exchange_order_id"],
        "instrument": row["instrument"],
        "exchange": row["exchange"],
        "mode": row["mode"],
        "side": row["side"],
        "order_type": row["order_type"],
        "price": row["price"],
        "size": row["size"],
        "filled_size": row["filled_size"],
        "average_price": row["average_price"],
        "status": row["status"],
        "time_in_force": row["time_in_force"],
        "error": row["error"],
        "leverage": row["leverage"],
        "reduce_only": row["reduce_only"],
        "wallet_public_id": row["wallet_public_id"],
        "operator_public_id": row["operator_public_id"],
        "plan_public_id": row["plan_public_id"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat() if row["updated_at"] is not None else None,
    }


def _serialize_execution_row(row: ExecutionRow) -> dict[str, Any]:
    """JSON-serialise an :class:`ExecutionRow` for MCP envelope details."""
    return {
        "public_id": row["public_id"],
        "trade_id": row["trade_id"],
        "exchange_order_id": row["exchange_order_id"],
        "client_order_id": row["client_order_id"],
        "instrument": row["instrument"],
        "exchange": row["exchange"],
        "side": row["side"],
        "size": row["size"],
        "price": row["price"],
        "fee": row["fee"],
        "fee_asset": row["fee_asset"],
        "status": row["status"],
        "executed_at": row["executed_at"].isoformat(),
        "wallet_public_id": row["wallet_public_id"],
        "operator_public_id": row["operator_public_id"],
        "liquidity_role": row["liquidity_role"],
    }


def _serialize_position_row(row: PositionRow) -> dict[str, Any]:
    """JSON-serialise a :class:`PositionRow` for MCP envelope details.

    ``timestamp`` is a :class:`datetime` natively; downstream
    :func:`json.dumps` (called by :func:`to_call_tool_result`) cannot
    encode it, so it is converted to ISO-8601 string.
    """
    mark_as_of = row.get("mark_as_of")
    return {
        "public_id": row["public_id"],
        "timestamp": row["timestamp"].isoformat(),
        "session_id": row["session_id"],
        "sequence_id": row["sequence_id"],
        "instrument": row["instrument"],
        "instrument_public_id": row["instrument_public_id"],
        "exchange": row["exchange"],
        "mode": row["mode"],
        "quantity": row["quantity"],
        "average_price": row["average_price"],
        "unrealized_pnl": row["unrealized_pnl"],
        "realized_pnl": row["realized_pnl"],
        "mark_price": row["mark_price"],
        "marked_at": row["marked_at"].isoformat() if row["marked_at"] else None,
        "mark_as_of": mark_as_of.isoformat() if mark_as_of is not None else None,
        "mark_stale": row.get("mark_stale", False),
        "source_venue_event_id": row["source_venue_event_id"],
        "position_cycle_public_id": row["position_cycle_public_id"],
        "wallet_public_id": row["wallet_public_id"],
    }


def _serialize_execution_plan_row(row: dict[str, Any]) -> dict[str, Any]:
    """JSON-serialise an :class:`ExecutionPlanRow` for MCP envelope details.

    The ``cancel_order`` tool returns the updated plan after
    the SCD2 transition. ``timestamp``, ``created_at``,
    ``cancel_requested_at`` and friends are :class:`datetime` natively;
    JSON encoding requires ISO-8601 strings.
    """

    def _iso(value: datetime | None) -> str | None:
        return value.isoformat() if value is not None else None

    return {
        "public_id": row["public_id"],
        "timestamp": _iso(row["timestamp"]),
        "session_id": row["session_id"],
        "sequence_id": row["sequence_id"],
        "plan_type": row["plan_type"],
        "status": row["status"],
        "instrument_public_id": row["instrument_public_id"],
        "exchange": row["exchange"],
        "mode": row["mode"],
        "shard_key": row["shard_key"],
        "wallet_public_id": row["wallet_public_id"],
        "operator_public_id": row["operator_public_id"],
        "side": row["side"],
        "total_quantity": row["total_quantity"],
        "filled_quantity": row["filled_quantity"],
        "created_at": _iso(row["created_at"]),
        "started_at": _iso(row["started_at"]),
        "completed_at": _iso(row["completed_at"]),
        "expires_at": _iso(row["expires_at"]),
        "cancel_requested_at": _iso(row["cancel_requested_at"]),
        "last_evaluated_at": _iso(row["last_evaluated_at"]),
        "last_error": row["last_error"],
        "idempotency_key": row["idempotency_key"],
        "cancel_idempotency_key": row.get("cancel_idempotency_key"),
        "parent_plan_public_id": row["parent_plan_public_id"],
        "position_cycle_public_id": row["position_cycle_public_id"],
    }


def _serialize_position_cycle_row(row: PositionCycleRow) -> dict[str, Any]:
    """JSON-serialise a :class:`PositionCycleRow` for MCP envelope details.

    All :class:`datetime` fields (``timestamp``, ``opened_at``, optional
    ``closed_at``) are converted to ISO-8601 strings so the envelope
    survives :func:`json.dumps` end-to-end.
    """
    return {
        "public_id": row["public_id"],
        "timestamp": row["timestamp"].isoformat(),
        "session_id": row["session_id"],
        "sequence_id": row["sequence_id"],
        "instrument_public_id": row["instrument_public_id"],
        "exchange": row["exchange"],
        "mode": row["mode"],
        "shard_key": row["shard_key"],
        "wallet_public_id": row["wallet_public_id"],
        "operator_public_id": row["operator_public_id"],
        "direction": row["direction"],
        "max_qty": row["max_qty"],
        "status": row["status"],
        "opened_at": row["opened_at"].isoformat(),
        "closed_at": row["closed_at"].isoformat() if row["closed_at"] is not None else None,
        "opening_command_public_id": row["opening_command_public_id"],
        "closing_command_public_id": row["closing_command_public_id"],
    }


def _serialize_signal_row(row: SignalRow) -> dict[str, Any]:
    """JSON-serialise a :class:`SignalRow` for MCP envelope details.

    ``timestamp`` and ``fired_at`` are :class:`datetime` natively;
    converted to ISO-8601 strings so :func:`json.dumps` can encode
    the envelope end-to-end.
    """
    return {
        "public_id": row["public_id"],
        "timestamp": row["timestamp"].isoformat(),
        "session_id": row["session_id"],
        "sequence_id": row["sequence_id"],
        "instrument": row["instrument"],
        "exchange": row["exchange"],
        "side": row["side"],
        "strength": row["strength"],
        "reason": row["reason"],
        "strategy_name": row["strategy_name"],
        "price": row["price"],
        "fired_at": row["fired_at"].isoformat(),
        "wallet_public_id": row["wallet_public_id"],
        "operator_public_id": row["operator_public_id"],
    }


def _serialize_candle_row(row: CandleRow) -> list[Any]:
    """JSON-serialise a :class:`CandleRow` as an OHLCV tuple.

    Emits a six-element list ``[open_at_iso, open, high, low, close,
    volume]``. The compact tuple shape — rather than a per-field
    dict — keeps the OHLCV envelope sized for typical 200-candle
    windows without inflating each row with redundant identity
    columns the caller does not need (``public_id`` /
    ``session_id`` / ``timeframe`` are constant across the
    requested window).
    """
    return [
        row["open_at"].isoformat(),
        row["open"],
        row["high"],
        row["low"],
        row["close"],
        row["volume"],
    ]


async def _resolve_target_wallets_for_mcp(
    *,
    claims: TokenClaims,
    repo: Repository,
    wallet_public_id: str | None,
) -> tuple[list[str] | None, bool]:
    """Mirror REST :func:`snapper.server.scoping.resolve_tradable_wallets`.

    The TRADE plane is the mirrored one on purpose. MCP callers are
    delegates acting as trade principals, so the wider read plane
    (``resolve_readable_wallets``, operator grants UNION the user's
    personal ``wallet_user_read_grants``) is deliberately not reachable
    from here: a read grant must never widen what a delegate can see or do
    through a tool call.

    Returns ``(wallet_public_ids, scope_violation)``. ``scope_violation``
    is ``True`` when the caller cannot legally see
    ``wallet_public_id`` — each tool maps the violation to its own
    entity-specific not-found error code (anti-enumeration: callers
    cannot tell whether the wallet exists or just isn't theirs).

    A caller granted ``IMPERSONATE_OPERATOR`` with no explicit ``wallet_public_id`` returns
    ``(None, False)`` so :meth:`Repository.get_orders` skips wallet
    filtering entirely. Other callers always go through
    :meth:`Repository.list_accessible_wallets_for_operators` keyed by
    every operator their token claims membership in.
    """
    if has_effective_permission(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
        Permission.IMPERSONATE_OPERATOR,
    ):
        if wallet_public_id is not None:
            return [wallet_public_id], False
        return None, False
    accessible = await repo.list_accessible_wallets_for_operators(
        list(claims.operator_public_ids), as_of=None
    )
    accessible_ids = [row["public_id"] for row in accessible]
    if wallet_public_id is not None:
        if wallet_public_id not in accessible_ids:
            return [], True
        return [wallet_public_id], False
    return accessible_ids, False


def _get_write_dependencies(
    repository_getter: Callable[[], Repository | None],
    caps_enforcer_getter: Callable[[], TradingCapsEnforcer | None],
) -> tuple[Repository, TradingCapsEnforcer]:
    """Return initialized write-path dependencies or raise a stable error."""
    repo = repository_getter()
    enforcer = caps_enforcer_getter()
    if repo is None or enforcer is None:
        raise RuntimeError(
            "Repository or caps enforcer not initialized; MCP tool dispatched "
            "before lifespan startup."
        )
    return repo, enforcer


_MCP_PROCESS_FACTORY_GETTERS: WeakKeyDictionary[
    MCPServer, Callable[[], ProcessLauncherService | None]
] = WeakKeyDictionary()


def bind_mcp_process_factory_getter(
    mcp_server: MCPServer,
    process_factory_getter: Callable[[], ProcessLauncherService | None],
) -> None:
    """Bind a lazy process-factory getter to an :class:`MCPServer` instance.

    Args:
        mcp_server: Server whose order tools consult the local trader's
            in-memory refusal state.
        process_factory_getter: Zero-arg callable returning the running
            :class:`ProcessLauncherService`, or ``None`` when unavailable.
    """
    _MCP_PROCESS_FACTORY_GETTERS[mcp_server] = process_factory_getter


def _trader_order_refusal_result(
    *,
    mcp_server: MCPServer | None,
    exchange: str,
    instrument: str,
    shard_key: str,
    order: RecoveryOrderTerms | None = None,
) -> CallToolResult | None:
    """Return the structured refusal envelope when the local trader refuses this shard.

    Args:
        mcp_server: Server whose bound process-factory getter is consulted,
            or ``None`` when no server context was passed.
        exchange: Effective execution exchange of the order.
        instrument: Native instrument symbol of the order.
        shard_key: Computed shard key of the order.
        order: Optional order terms enabling the wallet-proved Kraken Spot
            cash-sell exception when all constraints match.

    Returns:
        Failure :class:`CallToolResult` with ``error_code="trader_refusing_orders"``,
        or ``None`` when no local refusal applies.
    """
    if mcp_server is None:
        return None
    getter = _MCP_PROCESS_FACTORY_GETTERS.get(mcp_server)
    if getter is None:
        return None
    process_factory = getter()
    if not isinstance(process_factory, ProcessLauncherService):
        return None
    reason = process_factory.get_trader_order_refusal(
        exchange=exchange,
        instrument=instrument,
        shard_key=shard_key,
        order=order,
    )
    if reason is None:
        return None
    return to_call_tool_result(
        success=False,
        error_code="trader_refusing_orders",
        message=reason,
        details=sanitize_output(
            {
                "exchange": exchange,
                "instrument": instrument,
                "reason": reason,
            }
        ),
    )


def _trader_refusal_for_prepared(
    mcp_server: MCPServer,
    prepared: _PreparedManualOrder,
) -> CallToolResult | None:
    """Return the refusal of the local trader for a prepared manual order, if any.

    The caller has already answered a request whose idempotency key holds a
    plan, so a retry after a lost reply gets the stored outcome rather than
    this refusal.

    Args:
        mcp_server: Server whose bound process-factory getter is consulted.
        prepared: Order that passed every check before the caps.

    Returns:
        The ``trader_refusing_orders`` envelope, or ``None`` when the local
        trader accepts orders for the shard.
    """
    return _trader_order_refusal_result(
        mcp_server=mcp_server,
        exchange=prepared.exchange,
        instrument=prepared.instrument,
        shard_key=prepared.shard_key,
        order=RecoveryOrderTerms(
            exchange=prepared.exchange,
            mode=prepared.mode,
            instrument=prepared.instrument,
            side=prepared.side,
            leverage=prepared.leverage,
            reduce_only=prepared.reduce_only,
            wallet_public_id=prepared.wallet_public_id,
        ),
    )


def _manual_order_wallet_resolution_result(
    exc: WalletAmbiguousError | WalletUnresolvedError,
) -> CallToolResult:
    """Return the structured MCP envelope for manual-order wallet autolookup."""
    if isinstance(exc, WalletAmbiguousError):
        return to_call_tool_result(
            success=False,
            error_code="wallet_ambiguous",
            message="Multiple accessible live wallets matched; specify wallet_public_id.",
            details=sanitize_output({"candidate_wallet_public_ids": exc.candidates}),
        )
    return to_call_tool_result(
        success=False,
        error_code="wallet_unresolved",
        message="No accessible live wallet matched; specify wallet_public_id.",
        details=sanitize_output({"candidate_wallet_public_ids": exc.candidates}),
    )


def _manual_order_wallet_unresolved_result() -> CallToolResult:
    """Return the structured no-wallet envelope for live manual orders."""
    return _manual_order_wallet_resolution_result(WalletUnresolvedError(candidates=[]))


def _manual_order_instrument_identity_result(
    order: _ManualOrderInput, resolved_instrument_public_id: str | None
) -> CallToolResult:
    """Build the error envelope for a spoofed/unknown instrument identity.

    The caller-supplied ``instrument_public_id`` must match the ACTIVE
    instrument for the submitted ``(instrument, exchange)`` pair — the
    caps enforcer and USD oracle key on that identity, so a mismatched
    citation would evaluate quantity and daily-notional caps against
    the wrong (possibly cheaper) instrument.

    Args:
        order: The rejected manual-order input.
        resolved_instrument_public_id: The server-resolved identity,
            or ``None`` when no active instrument exists for the pair.

    Returns:
        The canonical failure envelope.
    """
    return to_call_tool_result(
        success=False,
        error_code="instrument_identity_mismatch",
        message=(
            "instrument_public_id does not match the active instrument for the "
            "submitted (instrument, exchange) pair"
        ),
        details=sanitize_output(
            {
                "instrument": order.instrument,
                "exchange": order.exchange,
                "instrument_public_id": order.instrument_public_id,
                "resolved_instrument_public_id": resolved_instrument_public_id,
            }
        ),
    )


def _manual_order_wallet_blank_result() -> CallToolResult:
    """Return the structured envelope for blank explicit wallet IDs."""
    return to_call_tool_result(
        success=False,
        error_code="invalid_argument",
        message="wallet_public_id must not be blank.",
        details=sanitize_output({"field": "wallet_public_id"}),
    )


def _inert_manual_order_flags(order: _ManualOrderInput, execution_exchange: str) -> tuple[str, ...]:
    """Name every requested flag the resolved venue will not act on.

    A flag the caller set and nothing reads is a silent lie by omission: the
    order succeeds, so the caller concludes the constraint was applied. Naming it
    on the accepted envelope costs nothing and removes the false belief.

    This now fires on paper alone. Everywhere else a dropped modifier is REFUSED
    rather than disclosed, because there the consequence is a real unclamped or
    unlevered submission against real money. Paper keeps the disclosure so a
    rehearsal of a workflow that is legitimate on Kraken is not blocked on the
    venue that exists to rehearse it.

    Args:
        order: The validated manual-order request.
        execution_exchange: The resolved execution venue.

    Returns:
        Requested-but-inert flag names, in a stable order. Empty when every
        requested flag is honoured.
    """
    return inert_flags(
        execution_exchange,
        leverage=order.leverage,
        post_only=order.post_only,
        reduce_only=order.reduce_only,
    )


def _manual_order_modifier_refusal_result(refusal: ModifierRefusal) -> CallToolResult:
    """Format a shared modifier refusal as the canonical MCP envelope.

    The DECISION is shared with the REST surface through
    :func:`snapper.application.trade.execution_modifiers.modifier_refusal`; only
    the wire shape differs. Keeping the decision in one place is what stops an
    order being refused for an agent and accepted for a human.

    Args:
        refusal: The transport-independent refusal decision.

    Returns:
        The canonical failure envelope.
    """
    return to_call_tool_result(
        success=False,
        error_code=refusal.error_code,
        message=refusal.message,
        details=sanitize_output(refusal.details),
    )


def _manual_order_market_data_only_result(order: _ManualOrderInput) -> CallToolResult:
    """Refuse a catalog instrument before creating any execution intent.

    Args:
        order: Identity-validated manual order targeting a non-tradable market.

    Returns:
        The same refusal code and capability reason used by REST order entry.
    """
    return to_call_tool_result(
        success=False,
        error_code="instrument_market_data_only",
        message="This instrument is not enabled for order execution on the requested venue.",
        details={
            "symbol": order.instrument,
            "exchange": order.exchange,
            "reason": (
                "SymbolExchangeCapability.can_trade is False for this "
                "(symbol, exchange); use an execution-capable instrument"
            ),
        },
    )


async def _resolve_manual_order_route(
    repo: Repository,
    claims: TokenClaims,
    order: _ManualOrderInput,
    manual_order_mode: ExecutionModeEnum,
    created_at: datetime,
) -> tuple[str, str] | CallToolResult:
    """Resolve the wallet and execution venue for one manual order, or refuse.

    Returns:
        The resolved ``(wallet_public_id, execution_exchange)`` pair, or the
        canonical refusal envelope when resolution fails.
    """
    if order.wallet_public_id is not None and order.wallet_public_id.strip() == "":
        return _manual_order_wallet_blank_result()
    if order.wallet_public_id is None and not claims.operator_public_ids:
        return _manual_order_wallet_unresolved_result()
    try:
        wallet_public_id = await resolve_wallet_or_default(
            repo,
            explicit_wallet_public_id=order.wallet_public_id,
            operator_public_ids=list(claims.operator_public_ids),
            mode=manual_order_mode,
        )
    except (WalletAmbiguousError, WalletUnresolvedError) as exc:
        return _manual_order_wallet_resolution_result(exc)
    await validate_user_wallet_scope(claims, wallet_public_id, repo)
    try:
        execution_exchange = await resolve_execution_venue(
            repo,
            order.exchange,
            manual_order_mode,
            wallet_public_id,
            created_at,
        )
    except ExecutionVenueError as exc:
        return to_call_tool_result(
            success=False,
            error_code=exc.error_code,
            message=str(exc.details["reason"]),
            details=sanitize_output(exc.details),
        )
    return wallet_public_id, execution_exchange


@dataclass
class _ManualOrderCall:
    """State of one ``submit_manual_order`` call.

    Attributes:
        tracker: Sequence tracker for the rows the call writes.
        user_public_id: The caller, once every access check of the request
            passed (permission, operator, wallet and instrument scope);
            ``None`` while any of them is outstanding or refused.
    """

    tracker: SequenceTracker
    user_public_id: str | None = None


@dataclass(frozen=True)
class _CheckedManualOrder:
    """Route and identity of a manual order that passed every check before the caps."""

    mode: ExecutionModeEnum
    wallet_public_id: str
    execution_exchange: str
    instrument_public_id: str


def _validate_manual_order_terms(order: _ManualOrderInput) -> None:
    """Check type, side, size and prices with the rule of the plan evaluator.

    Raises:
        ValueError: When the terms do not make up a valid manual order.
    """
    _MANUAL_ORDER_EVALUATOR.validate_params(
        {
            "order_type": order.order_type,
            "side": order.side,
            "quantity": order.quantity,
            "leverage": order.leverage,
            "price": order.price,
            "stop_price": order.stop_price,
        }
    )


async def _check_manual_order(
    repo: Repository,
    claims: TokenClaims,
    order: _ManualOrderInput,
    created_at: datetime,
    call: _ManualOrderCall | None = None,
) -> _CheckedManualOrder | CallToolResult:
    """Run every check of a manual order between its terms and the caps, without a write.

    ``submit_manual_order`` and ``preview_order`` share it, so that a preview
    can't accept what a real order would refuse here.

    Args:
        repo: Repository of the call.
        claims: Claims of the authenticated caller.
        order: Order with valid terms.
        created_at: Time at which wallet, venue and instrument are resolved.
        call: Records the caller once every access check passed, so a
            later refusal can tell a caller with access to the key's plan.

    Returns:
        The resolved order, or the envelope of the first refusal.
    """
    mode = derive_manual_execution_mode(order.exchange)
    ensure_operator_in_claims(claims, order.operator_public_id)
    route = await _resolve_manual_order_route(repo, claims, order, mode, created_at)
    if isinstance(route, CallToolResult):
        return route
    wallet_public_id, execution_exchange = route
    refusal = modifier_refusal(
        execution_exchange,
        order_type=order.order_type,
        leverage=order.leverage,
        post_only=order.post_only,
        reduce_only=order.reduce_only,
    )
    if refusal is not None:
        return _manual_order_modifier_refusal_result(refusal)
    resolved_instrument_public_id = await repo.get_instrument_public_id_by_symbol(
        order.instrument, order.exchange, created_at
    )
    if (
        resolved_instrument_public_id is None
        or order.instrument_public_id != resolved_instrument_public_id
    ):
        return _manual_order_instrument_identity_result(order, resolved_instrument_public_id)
    if isinstance(claims, MCPOAuthAccessTokenClaims):
        await validate_user_instrument_scope(
            claims, wallet_public_id, resolved_instrument_public_id, repo, as_of=created_at
        )
    if call is not None:
        call.user_public_id = claims.user_public_id or claims.username
    if not is_tradeable(order.instrument, order.exchange):
        return _manual_order_market_data_only_result(order)
    refusal = await manual_order_execution_refusal(
        repo,
        ManualOrderTerms(
            exchange=execution_exchange,
            instrument=order.instrument,
            instrument_public_id=resolved_instrument_public_id,
            order_type=order.order_type,
            quantity=Decimal(str(order.quantity)),
            price=Decimal(str(order.price)) if order.price is not None else None,
            stop_price=Decimal(str(order.stop_price)) if order.stop_price is not None else None,
            leverage=order.leverage,
            reduce_only=order.reduce_only,
            source_exchange=order.exchange,
        ),
        created_at,
    )
    if refusal is not None:
        return _manual_order_modifier_refusal_result(refusal)
    return _CheckedManualOrder(
        mode=mode,
        wallet_public_id=wallet_public_id,
        execution_exchange=execution_exchange,
        instrument_public_id=resolved_instrument_public_id,
    )


def _manual_order_submission(
    claims: TokenClaims, order: _ManualOrderInput, checked: _CheckedManualOrder
) -> TradeCommandSubmission:
    """Describe a checked manual order the way the caps enforcer needs it."""
    return TradeCommandSubmission(
        user_public_id=claims.user_public_id,
        operator_public_id=order.operator_public_id or claims.primary_operator_public_id,
        wallet_public_id=checked.wallet_public_id,
        instrument_public_id=order.instrument_public_id,
        command_type="create",
        side=order.side,
        order_type=order.order_type,
        quantity=Decimal(str(order.quantity)),
        price=Decimal(str(order.price)) if order.price is not None else None,
        source_surface=_MCP_SOURCE_SURFACE,
        idempotency_key=order.idempotency_key,
        execution_exchange=checked.execution_exchange,
        round_to_lot=True,
        leverage=order.leverage,
        reduce_only=order.reduce_only,
        ai_review_public_id=order.ai_review_public_id,
    )


async def _prepare_manual_order(
    *,
    repository_getter: Callable[[], Repository | None],
    caps_enforcer_getter: Callable[[], TradingCapsEnforcer | None],
    claims_getter: Callable[[], TokenClaims],
    order: _ManualOrderInput,
    call: _ManualOrderCall,
) -> _PreparedManualOrder | CallToolResult:
    """Validate access and precompute immutable rows for manual-order dispatch.

    MCP manual orders derive mode from the requested venue because the
    public tool intentionally exposes no mode parameter.

    Optional execution modifiers land exactly where the REST
    create-order route puts them, so neither surface invents a
    persistence shape the other cannot read:

        - ``leverage`` is written into the plan params only when
          supplied (REST does the same) and onto the command row
          unconditionally, because ``trade_commands.leverage`` is a
          real nullable column.
        - ``post_only`` is written onto the command row as well, and
          the executor forwards it to the venue: Kraken spot sends
          ``postOnly`` over ccxt and ``oflags=post`` natively, Kraken
          futures converts the order type ``lmt`` to ``post``.
        - ``reduce_only`` is a command column only; REST never writes
          it into plan params despite the ``manual_once`` docstring
          listing it, and mirroring REST beats mirroring that
          docstring.

    Both optional plan-params keys are omitted when the caller leaves
    the parameter at its default, so a call that passes none of the
    three produces the plan params of the pre-parity tool plus
    ``request_digest``. That digest of the request, without its
    idempotency key, lets a later request with the same key be told
    apart from an identical retry.
    """
    claims = claims_getter()
    _require_permission(claims, Permission.CREATE_ORDERS)
    _validate_manual_order_terms(order)
    validate_idempotency_key(order.idempotency_key)
    repo, enforcer = _get_write_dependencies(repository_getter, caps_enforcer_getter)
    created_at = datetime.now(UTC)
    checked = await _check_manual_order(repo, claims, order, created_at, call)
    if isinstance(checked, CallToolResult):
        return checked
    manual_order_mode = checked.mode
    wallet_public_id = checked.wallet_public_id
    execution_exchange = checked.execution_exchange
    if order.ai_review_public_id is not None:
        await validate_ai_review_citation(
            repo,
            ai_review_public_id=order.ai_review_public_id,
            expected_user_public_id=claims.user_public_id or claims.username,
            expected_wallet_public_id=wallet_public_id,
            expected_instrument_public_id=checked.instrument_public_id,
        )
    bus_time = dt.datetime.now(dt.UTC)
    shard_key = compute_shard_key(
        instrument=order.instrument,
        exchange=cast(OrderExchange, execution_exchange),
        mode=manual_order_mode,
        wallet_public_id=wallet_public_id,
        strategy_tag=None,
    )
    client_order_id = str(uuid7())
    resolved_operator_public_id = order.operator_public_id or claims.primary_operator_public_id
    user_public_id = claims.user_public_id or claims.username
    submission = _manual_order_submission(claims, order, checked)
    digest = _manual_order_digest(order)
    plan_row: ExecutionPlanInsertRow = {
        "plan_type": "manual_once",
        "created_by_user_id": user_public_id,
        "created_via": "api",
        "instrument_public_id": order.instrument_public_id,
        "exchange": execution_exchange,
        "mode": manual_order_mode,
        "shard_key": shard_key,
        "wallet_public_id": wallet_public_id,
        "operator_public_id": resolved_operator_public_id,
        "total_quantity": order.quantity,
        "side": order.side,
        "params": {
            "order_type": order.order_type,
            "side": order.side,
            "child_client_order_id": client_order_id,
            "native_instrument": order.instrument,
            **({"price": order.price} if order.price is not None else {}),
            **({"stop_price": order.stop_price} if order.stop_price is not None else {}),
            **({"leverage": order.leverage} if order.leverage is not None else {}),
            **({"post_only": order.post_only} if order.post_only else {}),
            REQUEST_DIGEST_PARAM: digest,
        },
        "status": "pending",
        "created_at": created_at,
        "idempotency_key": order.idempotency_key,
        "session_id": call.tracker.session_id,
        "sequence_id": call.tracker.next_sequence(_MCP_TOOL_STREAM),
        "timestamp": bus_time,
    }
    return _PreparedManualOrder(
        repo=repo,
        enforcer=enforcer,
        submission=submission,
        plan_row=plan_row,
        exchange=execution_exchange,
        instrument=order.instrument,
        mode=manual_order_mode,
        side=order.side,
        order_type=order.order_type,
        quantity=order.quantity,
        price=order.price,
        stop_price=order.stop_price,
        leverage=order.leverage,
        reduce_only=order.reduce_only,
        post_only=order.post_only,
        created_at=created_at,
        bus_time=bus_time,
        wallet_public_id=wallet_public_id,
        operator_public_id=resolved_operator_public_id,
        user_public_id=user_public_id,
        shard_key=shard_key,
        inert_flags=_inert_manual_order_flags(order, execution_exchange),
        client_order_id=client_order_id,
        tracker=call.tracker,
        request_digest=digest,
    )


def _manual_order_digest(order: _ManualOrderInput) -> str:
    """Return the request digest of a manual order, without its idempotency key."""
    return request_digest(
        {name: value for name, value in asdict(order).items() if name != "idempotency_key"}
    )


async def _early_refusal_answer(
    repository_getter: Callable[[], Repository | None],
    order: _ManualOrderInput,
    refusal: CallToolResult,
    checked_user_public_id: str | None,
) -> CallToolResult:
    """Answer a refusal of the checks before the caps after looking the key up.

    The refusal stays the answer only when no plan holds the key. Nothing is
    written or sent. See :func:`early_refusal_result`.

    Args:
        repository_getter: Zero-arg callable returning the repository.
        order: The refused request.
        refusal: The refusal of this request.
        checked_user_public_id: The caller once every access check of this
            request passed before the refusal, ``None`` otherwise.

    Returns:
        The answer for the refusal under this request's key.
    """
    repo = repository_getter()
    if repo is None:
        return first_request_may_have_sent_result(refusal)
    plan = await load_stored_key_plan(repo, order.idempotency_key)
    return early_refusal_result(
        refusal,
        plan,
        checked_user_public_id=checked_user_public_id,
        digest=_manual_order_digest(order),
    )


async def _insert_execution_plan_or_raise_conflict(
    repo: Repository,
    plan_row: ExecutionPlanInsertRow,
) -> str:
    """Insert a plan row and report a taken idempotency key to the caller.

    Only a violation of ``uq_ep_idempotency_key`` is a reused key; it raises
    :class:`_IdempotencyKeyTakenError`, so the caller answers with the stored
    outcome of the plan that holds the key. Any other
    integrity failure is logged in full server-side and surfaced to the MCP
    client as a fixed HTTP 500 message: the raw ``IntegrityError`` text
    carries SQL and bound parameters, which must never reach the
    LLM-facing tool result.
    """
    try:
        _plan_id, plan_public_id = await repo.insert_execution_plan(plan_row)
    except IntegrityError as exc:
        if is_execution_plan_idempotency_conflict(exc):
            raise _IdempotencyKeyTakenError from exc
        logger.error("MCP manual order plan insert failed: {}", exc)
        raise HTTPException(status_code=500, detail=_PLAN_INSERT_FAILED_DETAIL) from exc
    return plan_public_id


def _apply_manual_order_quantity(
    prepared: _PreparedManualOrder, executable_quantity: float | None
) -> _PreparedManualOrder:
    """Keep the plan and command on the lot size admitted by the live guard."""
    if executable_quantity is None:
        return prepared
    prepared.plan_row["total_quantity"] = executable_quantity
    return replace(prepared, quantity=executable_quantity)


def _build_manual_order_command_row(
    prepared: _PreparedManualOrder,
    plan_public_id: str,
    submitted_notional_usd: float | None = None,
) -> TradeCommandInsertRow:
    """Build the trade-command row after the plan public ID is known.

    ``leverage`` and ``reduce_only`` are taken from the prepared
    bundle rather than hardcoded, matching the REST create-order
    route which writes both columns unconditionally from the request
    body. A caller that supplies neither still yields ``None`` /
    ``False``, the exact values this builder emitted before the two
    fields became caller-controlled.

    Args:
        prepared: The validated manual-order preparation bundle.
        plan_public_id: Public id of the just-inserted execution plan.
        submitted_notional_usd: Admission-time USD quote from the caps
            guard, persisted as decision/accounting lineage on the
            command row (PnL Phase 1).

    Returns:
        The :class:`TradeCommandInsertRow` for the SQL insert.
    """
    return {
        "command_type": "create",
        "shard_key": prepared.shard_key,
        "exchange": prepared.exchange,
        "instrument": prepared.instrument,
        "mode": prepared.mode,
        "strategy_id": "manual",
        "client_order_id": prepared.client_order_id,
        "venue_client_id": prepared.client_order_id,
        "side": prepared.side,
        "order_type": prepared.order_type,
        "quantity": prepared.quantity,
        "price": prepared.price,
        "stop_price": prepared.stop_price,
        "leverage": prepared.leverage,
        "reduce_only": prepared.reduce_only,
        "post_only": prepared.post_only,
        "status": TradeCommandStatusEnum.CREATED,
        "created_at": prepared.created_at,
        "correlation_id": plan_public_id,
        "session_id": prepared.tracker.session_id,
        "sequence_id": prepared.tracker.next_sequence(_MCP_TOOL_STREAM),
        "timestamp": prepared.bus_time,
        "wallet_public_id": prepared.wallet_public_id,
        "operator_public_id": prepared.operator_public_id,
        "user_public_id": prepared.user_public_id,
        "plan_public_id": plan_public_id,
        "source_surface": _MCP_SOURCE_SURFACE,
        "ai_review_public_id": prepared.submission.ai_review_public_id,
        "submitted_notional_usd": submitted_notional_usd,
    }


async def _compensate_failed_plan_insert(
    repo: Repository,
    plan_public_id: str,
    bus_time: dt.datetime,
    exc: Exception,
    tracker: SequenceTracker,
) -> None:
    """Best-effort compensation when command persistence fails after plan insert."""
    logger.error(
        "MCP submit_manual_order command-insert failed for plan {}: {}",
        plan_public_id,
        exc,
    )
    try:
        await repo.update_execution_plan_status(
            public_id=plan_public_id,
            new_status="failed",
            bus_time=bus_time,
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence(_MCP_TOOL_STREAM),
            last_error=failed_plan_last_error(exc),
        )
    except Exception as comp_exc:
        logger.error(
            "MCP plan compensation to failed also failed for plan {}: {}",
            plan_public_id,
            comp_exc,
        )


@dataclass(frozen=True)
class _ToolAccess:
    """Claims and repository resolved for one MCP tool invocation."""

    claims: TokenClaims
    repo: Repository


def _require_tool_access(
    *,
    claims_getter: Callable[[], TokenClaims],
    repository_getter: Callable[[], Repository | None],
    permission: Permission,
) -> _ToolAccess:
    """Resolve claims and repository, raising on permission or lifecycle errors."""
    claims = claims_getter()
    _require_permission(claims, permission)
    repo = _get_repository_or_raise(repository_getter)
    return _ToolAccess(claims=claims, repo=repo)


def _require_ai_review_decision_access(
    *,
    claims_getter: Callable[[], TokenClaims],
    repository_getter: Callable[[], Repository | None],
) -> _ToolAccess:
    """Resolve tool access behind the shared AI-review decision projector.

    The decision tool's call gate deliberately reuses
    :func:`is_ai_review_decision_capable` — the exact predicate
    :data:`MCP_TOOL_VISIBILITY_POLICY` uses to decide whether the tool
    appears in a catalog — so a token that can SEE the tool can also
    CALL it, including the narrow historical permission-scope
    compatibility branch. Before this alignment the call gate was
    ``CREATE_ORDERS``, which both admitted order-creating principals
    holding no decision authority and diverged from visibility.

    Args:
        claims_getter: Accessor for the authenticated MCP caller's claims.
        repository_getter: Accessor for the repository singleton.

    Returns:
        Claims and repository for one decision-tool invocation.

    Raises:
        PermissionError: when the caller's effective grant does not
            project AI-review decision capability. Caught by MCPServer
            and returned to the client as a tool error.
    """
    claims = claims_getter()
    if not is_ai_review_decision_capable(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
    ):
        raise PermissionError(
            f"Tool requires permission "
            f"'{Permission.SUBMIT_AI_REVIEW_DECISION.value}' which is not "
            f"granted to this '{claims.role.value}' token."
        )
    repo = _get_repository_or_raise(repository_getter)
    return _ToolAccess(claims=claims, repo=repo)


def _get_tool_access_or_envelope(
    *,
    claims_getter: Callable[[], TokenClaims],
    repository_getter: Callable[[], Repository | None],
    permission: Permission,
) -> _ToolAccess | CallToolResult:
    """Resolve claims and repository, returning an error envelope when unavailable."""
    claims = claims_getter()
    permission_envelope = _envelope_for_permission_check(claims, permission)
    if permission_envelope is not None:
        return permission_envelope
    repo_or_envelope = _envelope_for_repository(repository_getter)
    if isinstance(repo_or_envelope, CallToolResult):
        return repo_or_envelope
    return _ToolAccess(claims=claims, repo=repo_or_envelope)


def _invalid_argument_result(message: str, details: dict[str, Any]) -> CallToolResult:
    """Return the standard invalid-argument MCP envelope."""
    return to_call_tool_result(
        success=False,
        error_code="invalid_argument",
        message=message,
        details=sanitize_output(details),
    )


def _wallet_scope_not_found_result(
    *,
    error_code: str,
    message: str,
    wallet_public_id: str | None,
) -> CallToolResult:
    """Collapse wallet-scope mismatches into the entity-specific not-found envelope."""
    return to_call_tool_result(
        success=False,
        error_code=error_code,
        message=message,
        details=sanitize_output({"wallet_public_id": wallet_public_id}),
    )


async def _resolve_wallet_ids_or_envelope(
    *,
    claims: TokenClaims,
    repo: Repository,
    wallet_public_id: str | None,
    error_code: str,
    message: str,
) -> tuple[list[str] | None, CallToolResult | None]:
    """Resolve wallet scope or return the corresponding anti-enumeration envelope."""
    wallet_ids, scope_violation = await _resolve_target_wallets_for_mcp(
        claims=claims,
        repo=repo,
        wallet_public_id=wallet_public_id,
    )
    if not scope_violation:
        return wallet_ids, None
    return (
        None,
        _wallet_scope_not_found_result(
            error_code=error_code,
            message=message,
            wallet_public_id=wallet_public_id,
        ),
    )


def _build_cancel_principal(claims: TokenClaims) -> AuthPrincipal:
    """Project MCP token claims into the cancel-service principal payload."""
    return AuthPrincipal(
        username=claims.username,
        role=claims.role,
        user_public_id=claims.user_public_id or claims.username,
        operator_public_ids=list(claims.operator_public_ids),
        operator_membership_public_ids=dict(claims.operator_membership_public_ids),
        primary_operator_public_id=claims.primary_operator_public_id or "",
        permissions=claims.permissions,
    )


def _map_cancel_exception_to_envelope(exc: Exception, plan_public_id: str) -> CallToolResult:
    """Map cancel-service domain exceptions into MCP error envelopes."""
    if isinstance(exc, (PlanNotFoundError, PlanScopeError)):
        return to_call_tool_result(
            success=False,
            error_code="order_not_found",
            message="No execution plan found for the given plan_public_id.",
            details=sanitize_output({"plan_public_id": plan_public_id}),
        )
    if isinstance(exc, PlanAlreadyTerminalError):
        return to_call_tool_result(
            success=False,
            error_code="already_terminal",
            message=f"Plan is already in terminal status {exc.status!r}.",
            details=sanitize_output({"plan_public_id": plan_public_id, "status": exc.status}),
        )
    if isinstance(exc, PlanCancelInProgressError):
        return to_call_tool_result(
            success=False,
            error_code="cancel_in_progress",
            message=(
                "Plan cancel already in progress with a different "
                "idempotency_key; retry with the original key or wait."
            ),
            details=sanitize_output({"plan_public_id": plan_public_id}),
        )
    if isinstance(exc, PlanCancelIdempotencyKeyMismatchError):
        return to_call_tool_result(
            success=False,
            error_code="idempotency_key_conflict",
            message=(
                "Plan already has a different cancel_idempotency_key; "
                "use the original key to obtain the cancel state."
            ),
            details=sanitize_output({"plan_public_id": plan_public_id}),
        )
    if isinstance(exc, PlanConcurrentChangeError):
        return to_call_tool_result(
            success=False,
            error_code="service_unavailable",
            message=(
                "Plan status changed concurrently before the cancel could be claimed; "
                "retry to surface the post-race state."
            ),
            details=sanitize_output({"plan_public_id": plan_public_id}),
        )
    if isinstance(exc, CapsViolationError):
        return to_call_tool_result(
            success=False,
            error_code="caps_violation",
            message="Caps enforcer rejected the cancel.",
            details=sanitize_output(
                {
                    "plan_public_id": plan_public_id,
                    "cap_type": exc.cap_type,
                    "attempted": exc.attempted,
                    "limit": exc.limit,
                }
            ),
        )
    if isinstance(exc, PlanCancelEmitError):
        return to_call_tool_result(
            success=False,
            error_code="service_unavailable",
            message=(
                "Failed to emit cancel command; plan compensated to "
                "failed. Executor recovery will re-emit on restart."
            ),
            details=sanitize_output({"plan_public_id": plan_public_id}),
        )
    raise exc


async def _list_instruments_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    exchange: str,
) -> dict[str, Any]:
    """Run the MCP instrument-listing read path."""
    access = _require_tool_access(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_MARKET_DATA,
    )
    rows = await access.repo.get_exchange_instruments(exchange, as_of=datetime.now(UTC))
    sanitized: dict[str, Any] = sanitize_output({"exchange": exchange, "instruments": sorted(rows)})
    return sanitized


async def _submit_ai_review_decision_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    review_id: str,
    decision: str,
    rationale: str | None,
) -> CallToolResult:
    """Run the AI-review decision MCP path."""
    access = _require_ai_review_decision_access(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
    )
    try:
        decision_enum = AiReviewDecisionEnum(decision)
    except ValueError:
        return to_call_tool_result(
            success=False,
            error_code="invalid_decision",
            message="decision must be 'approve' or 'reject'; got an "
            "unrecognised value (see details.decision).",
            details=sanitize_output({"decision": decision}),
        )
    result = await get_ai_review_service().submit_decision(
        review_public_id=review_id,
        caller_user_public_id=access.claims.user_public_id,
        decision=decision_enum,
        rationale=rationale,
        repo=access.repo,
        scope_grant_service=get_scope_grant_service(),
    )
    details: dict[str, Any] = dict(result.details)
    if result.status is not None:
        details["status"] = result.status.value
    if result.resolution_mode is not None:
        details["resolution_mode"] = result.resolution_mode.value
    if result.dispatch_version is not None:
        details["dispatch_version"] = result.dispatch_version
    idempotent_retry = result.error_code == ERROR_DECISION_ALREADY_RECORDED
    return to_call_tool_result(
        success=result.error_code is None or idempotent_retry,
        error_code=result.error_code,
        message=result.message,
        details=sanitize_output(details),
    )


async def _submit_market_view_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    research_round_public_id: str,
    payload: JsonObject,
) -> CallToolResult:
    """Validate and persist one authored market view through MCP."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.SUBMIT_MARKET_VIEW,
    )
    if isinstance(access, CallToolResult):
        return access
    try:
        submitted = SubmittedMarketView.model_validate_json(json.dumps(payload))
    except ValidationError as exc:
        return to_call_tool_result(
            success=False,
            error_code="invalid_market_view",
            message="Market view payload does not match the SubmittedMarketView contract.",
            details=cast(
                JsonObject,
                sanitize_output({"validation_error": str(exc)}),
            ),
        )
    row: MarketViewInsertRow = {
        "research_round_public_id": research_round_public_id,
        "as_of": submitted.as_of,
        "valid_until": submitted.valid_until,
        "regime": submitted.regime,
        "bias": submitted.bias,
        "confidence": submitted.confidence,
        "horizon_hours": submitted.horizon_hours,
        "key_risks": list(submitted.key_risks),
        "next_events": [
            {
                "when_utc": event.when_utc,
                "name": event.name,
                "severity": event.severity,
            }
            for event in submitted.next_events
        ],
        "rationale": submitted.rationale,
    }
    sources: list[MarketViewSourceInsertRow] = [
        {
            "url": source.url,
            "title": source.title,
            "retrieved_at": source.retrieved_at,
        }
        for source in submitted.sources
    ]
    submitted_at = datetime.now(UTC)
    try:
        market_view_public_id = await access.repo.insert_market_view(
            row,
            sources,
            submitted_at=submitted_at,
        )
    except ValueError as exc:
        error_message = str(exc)
        error_code = _MARKET_VIEW_INSERT_ERROR_CODES.get(error_message)
        if error_code is None:
            raise
        return to_call_tool_result(
            success=False,
            error_code=error_code,
            message="Market view submission was rejected.",
            details=cast(
                JsonObject,
                sanitize_output(
                    {
                        "research_round_public_id": research_round_public_id,
                        "reason": error_message,
                    }
                ),
            ),
        )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message="Market view submitted.",
        details=cast(
            JsonObject,
            sanitize_output(
                {
                    "market_view_public_id": market_view_public_id,
                    "research_round_public_id": research_round_public_id,
                }
            ),
        ),
    )


async def _get_latest_research_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
) -> CallToolResult:
    """Return the latest market view eligible at the server clock."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_MARKET_VIEWS,
    )
    if isinstance(access, CallToolResult):
        return access
    replay_at = datetime.now(UTC)
    market_view = await access.repo.get_latest_market_view(replay_at=replay_at)
    if market_view is None:
        return to_call_tool_result(
            success=True,
            error_code=None,
            message="No current market view is available.",
            details={"market_view": None},
        )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message="Returned the current market view.",
        details=cast(
            JsonObject,
            sanitize_output({"market_view": serialize_market_view(market_view)}),
        ),
    )


async def _list_orders_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    wallet_public_id: str | None,
    status: str | None,
    exchange: str | None,
    instrument: str | None,
    limit: int,
    offset: int,
) -> CallToolResult:
    """Run the list-orders MCP read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_ORDERS,
    )
    if isinstance(access, CallToolResult):
        return access
    if limit < 0 or offset < 0:
        return _invalid_argument_result(
            "limit and offset must be non-negative integers.",
            {"limit": limit, "offset": offset},
        )
    if status is not None and status not in _ORDER_STATUS_VALUES:
        return _invalid_argument_result(
            "status must be one of OrderStatusEnum members (see details.allowed_status).",
            {"status": status, "allowed_status": sorted(_ORDER_STATUS_VALUES)},
        )
    now = datetime.now(UTC)
    wallet_ids, scope_envelope = await _resolve_wallet_ids_or_envelope(
        claims=access.claims,
        repo=access.repo,
        wallet_public_id=wallet_public_id,
        error_code="order_not_found",
        message="No orders found for the given filters.",
    )
    if scope_envelope is not None:
        return scope_envelope
    clamped_limit = min(limit, _LIST_ORDERS_LIMIT_CAP)
    rows = await access.repo.get_orders(
        limit=clamped_limit,
        offset=offset,
        as_of=now,
        symbol=instrument,
        exchange=exchange,
        status=status,
        wallet_public_ids=wallet_ids,
    )
    total = await access.repo.get_orders_total_count(
        as_of=now,
        symbol=instrument,
        exchange=exchange,
        status=status,
        wallet_public_ids=wallet_ids,
    )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned {len(rows)} of {total} matching orders.",
        details=sanitize_output(
            {
                "orders": [_serialize_order_row(row) for row in rows],
                "total_count": total,
            }
        ),
    )


async def _get_order_status_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    command_public_id: str,
) -> CallToolResult:
    """Run the get-order-status MCP read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_ORDERS,
    )
    if isinstance(access, CallToolResult):
        return access
    now = datetime.now(UTC)
    accessible_wallets, _ = await _resolve_target_wallets_for_mcp(
        claims=access.claims,
        repo=access.repo,
        wallet_public_id=None,
    )
    command_row = await access.repo.get_trade_command_by_public_id(command_public_id, as_of=now)
    if command_row is None:
        return to_call_tool_result(
            success=False,
            error_code="order_not_found",
            message="No trade command found for the given command_public_id.",
            details=sanitize_output({"command_public_id": command_public_id}),
        )
    if accessible_wallets is not None and command_row["wallet_public_id"] not in accessible_wallets:
        return to_call_tool_result(
            success=False,
            error_code="order_not_found",
            message="No trade command found for the given command_public_id.",
            details=sanitize_output({"command_public_id": command_public_id}),
        )
    order_row = await access.repo.get_order_by_command_public_id(command_public_id, as_of=now)
    if order_row is None:
        return to_call_tool_result(
            success=True,
            error_code=None,
            message="Trade command exists but exchange has not acknowledged the order yet.",
            details=sanitize_output(
                {
                    "command_public_id": command_public_id,
                    "plan_public_id": command_row["plan_public_id"],
                    "wallet_public_id": command_row["wallet_public_id"],
                    "status": "pending_dispatch",
                    "command_status": command_row["status"],
                    "last_error": command_row["last_error"],
                    "execution_history": [],
                }
            ),
        )
    executions = await access.repo.get_executions_for_order(
        order_public_id=order_row["public_id"], as_of=now
    )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Order found in status {order_row['status']!r}.",
        details=sanitize_output(
            {
                "order": _serialize_order_row(order_row),
                "execution_history": [
                    _serialize_execution_row(execution) for execution in executions
                ],
            }
        ),
    )


async def _list_positions_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    wallet_public_id: str | None,
    exchange: str | None,
    instrument: str | None,
) -> CallToolResult:
    """Run the list-positions MCP read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_POSITIONS,
    )
    if isinstance(access, CallToolResult):
        return access
    now = datetime.now(UTC)
    wallet_ids, scope_envelope = await _resolve_wallet_ids_or_envelope(
        claims=access.claims,
        repo=access.repo,
        wallet_public_id=wallet_public_id,
        error_code="position_not_found",
        message="No positions found for the given filters.",
    )
    if scope_envelope is not None:
        return scope_envelope
    rows = await access.repo.get_positions(
        as_of=now,
        wallet_public_ids=wallet_ids,
        current_marks=True,
    )
    filtered = [
        row
        for row in rows
        if (exchange is None or row["exchange"] == exchange)
        and (instrument is None or row["instrument"] == instrument)
    ]
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned {len(filtered)} matching positions.",
        details=sanitize_output(
            {
                "positions": [_serialize_position_row(row) for row in filtered],
                "count": len(filtered),
            }
        ),
    )


async def _list_venue_account_states_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    wallet_public_id: str | None,
    exchange: str | None,
) -> CallToolResult:
    """Run the shared account and reconciliation truth read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_ACCOUNT_STATE,
    )
    if isinstance(access, CallToolResult):
        return access
    now = datetime.now(UTC)
    wallet_ids, scope_envelope = await _resolve_wallet_ids_or_envelope(
        claims=access.claims,
        repo=access.repo,
        wallet_public_id=wallet_public_id,
        error_code="account_state_not_found",
        message="No venue account states found for the given filters.",
    )
    if scope_envelope is not None:
        return scope_envelope
    contexts = await access.repo.get_portfolio_reconciliation_read_contexts(wallet_ids)
    states = [
        build_portfolio_account_state(
            context["account_state"],
            now,
            build_portfolio_reconciliation_view(context, now),
            duplicate_active_rows=context["duplicate_active_rows"],
        )
        for context in contexts
        if exchange is None or context["account_state"]["exchange"] == exchange
    ]
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned {len(states)} venue account states.",
        details=sanitize_output(
            {
                "account_states": [state.model_dump(mode="json") for state in states],
                "count": len(states),
            }
        ),
    )


async def _get_position_cycle_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    cycle_public_id: str,
) -> CallToolResult:
    """Run the get-position-cycle MCP read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_POSITIONS,
    )
    if isinstance(access, CallToolResult):
        return access
    now = datetime.now(UTC)
    accessible_wallets, _ = await _resolve_target_wallets_for_mcp(
        claims=access.claims,
        repo=access.repo,
        wallet_public_id=None,
    )
    cycle_row = await access.repo.get_position_cycle_by_public_id(cycle_public_id, as_of=now)
    if cycle_row is None or (
        accessible_wallets is not None and cycle_row["wallet_public_id"] not in accessible_wallets
    ):
        return to_call_tool_result(
            success=False,
            error_code="position_cycle_not_found",
            message="No position cycle found for the given cycle_public_id.",
            details=sanitize_output({"cycle_public_id": cycle_public_id}),
        )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Position cycle found in status {cycle_row['status']!r}.",
        details=sanitize_output({"position_cycle": _serialize_position_cycle_row(cycle_row)}),
    )


async def _get_ai_review_aftermath_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    review_public_id: str,
) -> CallToolResult:
    """Run the scoped terminal AI-review aftermath MCP read path.

    Args:
        repository_getter: Deferred repository singleton accessor.
        claims_getter: Accessor for the authenticated caller's claims.
        review_public_id: Public identifier of the review to project.

    Returns:
        Canonical MCP envelope containing the aftermath or a stable read error.
    """
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_SIGNALS,
    )
    if isinstance(access, CallToolResult):
        return access
    as_of = datetime.now(UTC)
    delegate = await access.repo.get_ai_delegate_by_user_public_id(access.claims.user_public_id)
    if delegate is None:
        return to_call_tool_result(
            success=False,
            error_code="not_a_delegate",
            message="AI review aftermath requires a registered AI delegate caller.",
            details={},
        )
    review = await access.repo.get_ai_review(review_public_id)
    if review is None:
        return to_call_tool_result(
            success=False,
            error_code=ERROR_REVIEW_NOT_FOUND,
            message=_REVIEW_AFTERMATH_NOT_FOUND_MESSAGE,
            details=sanitize_output({"review_public_id": review_public_id}),
        )
    scope_ok = await get_scope_grant_service().has_grant_for_delegate(
        delegate_public_id=delegate["public_id"],
        wallet_public_id=review["wallet_public_id"],
        instrument_public_id=review["instrument_public_id"],
        as_of=None,
    )
    if not scope_ok:
        return to_call_tool_result(
            success=False,
            error_code=ERROR_REVIEW_NOT_FOUND,
            message=_REVIEW_AFTERMATH_NOT_FOUND_MESSAGE,
            details=sanitize_output({"review_public_id": review_public_id}),
        )
    if review["status"] not in TERMINAL_AI_REVIEW_STATUSES:
        return to_call_tool_result(
            success=False,
            error_code="review_not_terminal",
            message="AI review aftermath is available only after terminal resolution.",
            details=sanitize_output(
                {
                    "review_public_id": review_public_id,
                    "status": review["status"],
                }
            ),
        )
    aftermath = await access.repo.get_ai_review_aftermath(review_public_id, as_of=as_of)
    if aftermath is None:
        return to_call_tool_result(
            success=False,
            error_code=ERROR_REVIEW_NOT_FOUND,
            message=_REVIEW_AFTERMATH_NOT_FOUND_MESSAGE,
            details=sanitize_output({"review_public_id": review_public_id}),
        )
    response = AiReviewAftermathResponse.model_validate(aftermath)
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=(
            f"Returned aftermath with {len(response.orders)} orders, "
            f"{len(response.executions)} executions, and "
            f"{len(response.current_positions)} current positions."
        ),
        details=sanitize_output({"aftermath": response.model_dump(mode="json")}),
    )


async def _cancel_order_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    caps_enforcer_getter: Callable[[], TradingCapsEnforcer | None],
    claims_getter: Callable[[], TokenClaims],
    tracker_getter: Callable[[], SequenceTracker | None],
    plan_public_id: str,
    idempotency_key: str,
) -> CallToolResult:
    """Run the cancel-order MCP write path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.CANCEL_ORDERS,
    )
    if isinstance(access, CallToolResult):
        return access
    enforcer = caps_enforcer_getter()
    if enforcer is None:
        return to_call_tool_result(
            success=False,
            error_code="service_unavailable",
            message=(
                "Caps enforcer not yet initialized; MCP cancel dispatched before lifespan startup."
            ),
            details=sanitize_output({}),
        )
    if not idempotency_key or len(idempotency_key) > IDEMPOTENCY_KEY_MAX_LENGTH:
        return _invalid_argument_result(
            (
                f"idempotency_key must be 1-{IDEMPOTENCY_KEY_MAX_LENGTH} chars; "
                "matches the execution_plans.cancel_idempotency_key column width."
            ),
            {
                "idempotency_key_length": len(idempotency_key) if idempotency_key else 0,
                "max_length": IDEMPOTENCY_KEY_MAX_LENGTH,
            },
        )
    tracker = tracker_getter() or SequenceTracker()
    try:
        if isinstance(access.claims, MCPOAuthAccessTokenClaims):
            updated = await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=plan_public_id,
                    idempotency_key=idempotency_key,
                    principal=_build_cancel_principal(access.claims),
                    repo=access.repo,
                    tracker=tracker,
                    caps_enforcer=enforcer,
                )
            )
        else:
            updated = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id=plan_public_id,
                idempotency_key=idempotency_key,
                principal=_build_cancel_principal(access.claims),
                repo=access.repo,
                tracker=tracker,
                caps_enforcer=enforcer,
            )
    except (
        PlanAlreadyTerminalError,
        PlanCancelEmitError,
        PlanCancelIdempotencyKeyMismatchError,
        PlanCancelInProgressError,
        PlanConcurrentChangeError,
        PlanNotFoundError,
        PlanScopeError,
        CapsViolationError,
    ) as exc:
        return _map_cancel_exception_to_envelope(exc, plan_public_id)
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Cancel claimed; plan now in status {updated['status']!r}.",
        details=sanitize_output(
            {"plan": _serialize_execution_plan_row(cast(dict[str, Any], updated))}
        ),
    )


async def _get_ohlcv_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    exchange: str,
    instrument: str,
    timeframe: str,
    since: str | None,
    until: str | None,
    limit: int,
) -> CallToolResult:
    """Run the OHLCV MCP read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_MARKET_DATA,
    )
    if isinstance(access, CallToolResult):
        return access
    if limit < 0:
        return _invalid_argument_result("limit must be a non-negative integer.", {"limit": limit})
    if timeframe not in _VALID_OHLCV_TIMEFRAMES:
        return _invalid_argument_result(
            "timeframe must be one of the supported intervals (see details.allowed_timeframes).",
            {"timeframe": timeframe, "allowed_timeframes": sorted(_VALID_OHLCV_TIMEFRAMES)},
        )
    if (since is None) != (until is None):
        return _invalid_argument_result(
            (
                "since and until must be supplied together for range mode; "
                "omit both for latest-as-of mode."
            ),
            {"since": since, "until": until},
        )
    try:
        parsed_since = _parse_iso8601_utc(since) if since is not None else None
        parsed_until = _parse_iso8601_utc(until) if until is not None else None
    except ValueError as exc:
        return _invalid_argument_result(
            "since and until must be ISO 8601 UTC strings (e.g. '2026-01-01T00:00:00Z').",
            {"since": since, "until": until, "error": str(exc)},
        )
    range_mode = parsed_since is not None
    rows = await access.repo.get_candles(
        instrument=instrument,
        timeframe=timeframe,
        start=parsed_since,
        end=parsed_until,
        exchange=cast(Any, exchange),
        as_of=None,
        limit=min(limit, _OHLCV_LIMIT_CAP),
        order="asc" if range_mode else "desc",
    )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned {len(rows)} candles.",
        details=sanitize_output(
            {
                "candles": [_serialize_candle_row(row) for row in rows],
                "mode": "range" if range_mode else "latest_as_of",
            }
        ),
    )


async def _list_recent_signals_tool(
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    since: str,
    instrument: str | None,
    strategy: str | None,
    exchange: str | None,
    wallet_public_id: str | None,
    limit: int,
) -> CallToolResult:
    """Run the recent-signals MCP read path."""
    access = _get_tool_access_or_envelope(
        claims_getter=claims_getter,
        repository_getter=repository_getter,
        permission=Permission.READ_SIGNALS,
    )
    if isinstance(access, CallToolResult):
        return access
    if limit < 0:
        return _invalid_argument_result("limit must be a non-negative integer.", {"limit": limit})
    if not since:
        return _invalid_argument_result(
            "since is required (ISO 8601 UTC timestamp).",
            {"since": since},
        )
    try:
        parsed_since = _parse_iso8601_utc(since)
    except ValueError as exc:
        return _invalid_argument_result(
            "since must be an ISO 8601 UTC string (e.g. '2026-04-25T10:00:00Z').",
            {"since": since, "error": str(exc)},
        )
    now = datetime.now(UTC)
    wallet_ids, scope_envelope = await _resolve_wallet_ids_or_envelope(
        claims=access.claims,
        repo=access.repo,
        wallet_public_id=wallet_public_id,
        error_code="signal_not_found",
        message="No signals found for the given filters.",
    )
    if scope_envelope is not None:
        return scope_envelope
    rows = await access.repo.get_signals(
        since=parsed_since,
        limit=min(limit, _LIST_SIGNALS_LIMIT_CAP),
        as_of=now,
        instrument=instrument,
        strategy=strategy,
        exchange=exchange,
        wallet_public_ids=wallet_ids,
    )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned {len(rows)} matching signals.",
        details=sanitize_output(
            {
                "signals": [_serialize_signal_row(row) for row in rows],
                "count": len(rows),
            }
        ),
    )


_ANTICIPATED_REJECTIONS: tuple[type[Exception], ...] = (
    CapsViolationError,
    HTTPException,
    IntegrityError,
    LookupError,
    PermissionError,
    RuntimeError,
    ValueError,
)
"""Deliberate rejection types whose messages ARE the MCP client contract.

The list is closed on purpose: a genuinely unexpected crash (``TypeError``,
``AttributeError``, …) falls through to the SDK's masking and reaches the
client only as ``Error executing tool <name>``, which is the one improvement
of mcp 2.1.1 worth keeping. ``HTTPException`` belongs here rather than being
re-raised: on the JSON-RPC tool path no ASGI handler ever sees it — the SDK
would mask it as a crash — and its ``str`` carries the status and detail the
retrying client needs to tell the 409 idempotency conflict from a failure.
Both adversarial reviewers independently proved the pass-through variant
masked exactly that conflict.
"""


def _anticipated[**ParamsT, ResultT](
    fn: Callable[ParamsT, Coroutine[Any, Any, ResultT]],
) -> Callable[ParamsT, Coroutine[Any, Any, ResultT]]:
    """Mark every deliberate tool rejection as anticipated for the MCP SDK.

    mcp 2.1.1 surfaces only :class:`ToolError` messages to the client and
    masks every other exception as ``Error executing tool <name>``. This
    server's tools deliberately raise typed domain rejections —
    :class:`PermissionError` carrying stable classifier codes,
    :class:`ValueError` for argument rejections (including unexpected
    repository ones, which a pinned test requires to stay observable),
    :class:`RuntimeError` for lifecycle faults, :class:`IntegrityError`
    re-raises, and the 409 :class:`HTTPException` idempotency conflict —
    whose messages ARE the client contract asserted by the MCP test suite.
    Re-raising them as ``ToolError`` restores that contract under the new
    SDK; anything outside :data:`_ANTICIPATED_REJECTIONS` stays masked as
    the crash it is, and a protocol-level :class:`MCPError` propagates
    unchanged.

    Args:
        fn: The undecorated async tool function.

    Returns:
        The wrapped tool function, signature-preserving so the SDK still
        derives the input schema from the original annotations.
    """

    @functools.wraps(fn)
    async def surfaced(*args: ParamsT.args, **kwargs: ParamsT.kwargs) -> ResultT:
        """Invoke the tool, converting deliberate raises into tool errors.

        Returns:
            The tool function's result, unchanged.
        """
        try:
            return await fn(*args, **kwargs)
        except ToolError, MCPError:
            raise
        except _ANTICIPATED_REJECTIONS as exc:
            raise ToolError(str(exc)) from exc

    return surfaced


def _register_pending_work_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
) -> None:
    """Register the permission-scoped wake recovery tools."""
    read_only = ToolAnnotations(
        read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
    )

    @mcp_server.tool(annotations=read_only)
    @_anticipated
    async def list_pending_ai_reviews(
        limit: Annotated[int, Field(strict=True, ge=1, le=50)] = 10,
    ) -> CallToolResult:
        """List live CONSULT reviews the calling delegate can decide on.

        Args:
            limit: Maximum number of reviews to return, earliest deadline first.

        Returns:
            Canonical envelope with ``details.reviews`` containing consults.
        """
        access = _require_ai_review_decision_access(
            claims_getter=claims_getter, repository_getter=repository_getter
        )
        caller_id = access.claims.user_public_id
        delegate = await access.repo.get_ai_delegate_by_user_public_id(caller_id)
        if delegate is None:
            return to_call_tool_result(
                success=False,
                error_code=ERROR_NOT_AUTHORIZED,
                message="Caller is not registered as an AI delegate.",
                details={"caller_user_public_id": caller_id},
            )
        rows = await access.repo.list_decidable_ai_reviews(
            delegate_public_id=delegate["public_id"], now=datetime.now(UTC), limit=limit
        )
        return to_call_tool_result(
            success=True,
            error_code=None,
            message=f"Returned {len(rows)} pending AI reviews.",
            details=cast(
                JsonObject,
                sanitize_output({"reviews": [serialize_pending_ai_review(row) for row in rows]}),
            ),
        )

    @mcp_server.tool(annotations=read_only)
    @_anticipated
    async def list_pending_research_rounds(
        limit: Annotated[int, Field(strict=True, ge=1, le=20)] = 5,
    ) -> CallToolResult:
        """List research rounds still accepting market views.

        Args:
            limit: Maximum number of rounds to return, oldest first.

        Returns:
            Canonical envelope with ``details.rounds`` containing pending rounds.
        """
        access = _get_tool_access_or_envelope(
            claims_getter=claims_getter,
            repository_getter=repository_getter,
            permission=Permission.SUBMIT_MARKET_VIEW,
        )
        if isinstance(access, CallToolResult):
            return access
        rows = await access.repo.list_pending_ai_research_rounds(limit=limit)
        return to_call_tool_result(
            success=True,
            error_code=None,
            message=f"Returned {len(rows)} pending research rounds.",
            details=cast(
                JsonObject,
                sanitize_output(
                    {"rounds": [serialize_pending_research_round(row) for row in rows]}
                ),
            ),
        )


def _preview_result(
    order: _ManualOrderInput,
    checked: _CheckedManualOrder,
    outcome: Guard | CapsViolationError,
    costs: JsonObject,
) -> CallToolResult:
    """Describe what the caps said about a checked paper order, and what it would cost."""
    refused = isinstance(outcome, CapsViolationError)
    refusal: JsonObject | None = None
    if isinstance(outcome, CapsViolationError):
        refusal = {
            "code": outcome.cap_type,
            "attempted": outcome.attempted,
            "limit": outcome.limit,
            "detail": outcome.detail,
        }
    message = "This order would be accepted now. Nothing was sent, stored or reserved."
    if refused:
        message = "A limit would refuse this order. Nothing was sent or stored."
    elif costs["market_price_missing"]:
        message = (
            "This order would be accepted now, but then cancelled without a fill, because "
            "there is no current market price. Nothing was sent, stored or reserved."
        )
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=message,
        details=sanitize_output(
            {
                "would_be_accepted": not refused,
                "refusal": refusal,
                "checked_at": datetime.now(UTC).isoformat(),
                "wallet_public_id": checked.wallet_public_id,
                "exchange": checked.execution_exchange,
                "instrument": order.instrument,
                "instrument_public_id": checked.instrument_public_id,
                "side": order.side,
                "order_type": order.order_type,
                "quantity": order.quantity,
                "price": order.price,
                "stop_price": order.stop_price,
                "leverage": order.leverage,
                "value_usd": (
                    None
                    if isinstance(outcome, CapsViolationError)
                    else outcome.submitted_notional_usd
                ),
                **costs,
                "ignored_flags": list(_inert_manual_order_flags(order, checked.execution_exchange)),
            }
        ),
    )


async def _preview_paper_order(
    repo: Repository,
    enforcer: TradingCapsEnforcer,
    claims: TokenClaims,
    order: _ManualOrderInput,
    mcp_server: MCPServer | None = None,
) -> CallToolResult:
    """Check a paper order like a real one, up to the point where it would be stored.

    The guard of the caps only reads for a paper order without an AI review. It
    is entered and left again, and no plan or command is written in between.

    Args:
        repo: Repository of the call.
        enforcer: Enforcer that also guards real orders.
        claims: Claims of the authenticated caller, whose limits apply.
        order: Order to check.
        mcp_server: Optional server whose bound process-factory getter is
            checked for local trader refusals.

    Returns:
        The verdict, or the envelope of the first refusal before the caps.
    """
    _, scope_refusal = await _resolve_wallet_ids_or_envelope(
        claims=claims,
        repo=repo,
        wallet_public_id=order.wallet_public_id,
        error_code="wallet_not_found",
        message="No wallet found for this ID.",
    )
    if scope_refusal is not None:
        return scope_refusal
    if order.exchange != ExchangeEnum.PAPER:
        return to_call_tool_result(
            success=False,
            error_code="live_preview_unavailable",
            message="The preview works for the exchange 'paper' only.",
            details=sanitize_output({"exchange": order.exchange}),
        )
    try:
        _validate_manual_order_terms(order)
    except ValueError as exc:
        return _invalid_argument_result(str(exc), {})
    checked = await _check_manual_order(repo, claims, order, datetime.now(UTC))
    if isinstance(checked, CallToolResult):
        return checked
    shard_key = compute_shard_key(
        instrument=order.instrument,
        exchange=cast(OrderExchange, checked.execution_exchange),
        mode=checked.mode,
        wallet_public_id=checked.wallet_public_id,
        strategy_tag=None,
    )
    trader_refusal = _trader_order_refusal_result(
        mcp_server=mcp_server,
        exchange=checked.execution_exchange,
        instrument=order.instrument,
        shard_key=shard_key,
        order=RecoveryOrderTerms(
            exchange=checked.execution_exchange,
            mode=checked.mode,
            instrument=order.instrument,
            side=order.side,
            leverage=order.leverage,
            reduce_only=order.reduce_only,
            wallet_public_id=checked.wallet_public_id,
        ),
    )
    if trader_refusal is not None:
        return trader_refusal
    submission = _manual_order_submission(claims, order, checked)
    outcome: Guard | CapsViolationError
    try:
        async with enforcer.guard(submission) as guard:
            guard.mark_exemption_audited()
            outcome = guard
    except CapsViolationError as exc:
        outcome = exc
    costs = await preview_costs(repo, enforcer, submission, order.instrument)
    return _preview_result(order, checked, outcome, costs)


def _register_order_preview_tool(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    caps_enforcer_getter: Callable[[], TradingCapsEnforcer | None],
    claims_getter: Callable[[], TokenClaims],
) -> None:
    """Register the read-only preview of an order, and the proposals that rely on it.

    Args:
        mcp_server: Server that gets the tool.
        repository_getter: Returns the repository, or ``None`` before startup.
        caps_enforcer_getter: Returns the enforcer, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
    """

    @_anticipated
    async def preview(claims: TokenClaims, order: PaperOrderPreview) -> CallToolResult:
        """Check an order for this login with the dependencies of the server."""
        repo, enforcer = _get_write_dependencies(repository_getter, caps_enforcer_getter)
        checked_input = _ManualOrderInput(
            **order.model_dump(),
            idempotency_key="",
            operator_public_id=None,
            ai_review_public_id=None,
        )
        return await _preview_paper_order(
            repo, enforcer, claims, checked_input, mcp_server=mcp_server
        )

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
        )
    )
    @_anticipated
    async def preview_order(order: PaperOrderPreview) -> CallToolResult:
        """Check whether a paper order would be accepted now. It sends and stores nothing.

        The order goes through the same checks as a real one: instrument, wallet,
        size, price and the limits of this login. The answer counts for this moment
        only. Nothing is reserved, and the same order can be refused later.

        Args:
            order: The order to check.

        Returns:
            Envelope with these ``details``: ``would_be_accepted``, ``refusal``
            with the limit that refuses the order, the order as it was checked,
            ``value_usd`` (``null`` when there is no price), ``reference_price``
            (the market price with its currency, venue and time),
            ``estimated_fee`` (amount, currency, rate and the price it is based
            on), ``market_price_missing`` (when true, the order would be accepted and
            then cancelled without a fill), ``ignored_flags`` and ``checked_at``.
            The real fill price and fee can differ. An order that fails before the limits, for example
            for an unknown instrument, returns an error with the code of a real
            order. An unknown wallet and one that this login may not see both
            return ``wallet_not_found``.
        """
        claims = claims_getter()
        if not is_mcp_tool_visible(_PREVIEW_TOOL, claims):
            raise PermissionError(f"This login may not use {_PREVIEW_TOOL}.")
        return await preview(claims, order)

    register_order_proposal_tools(
        mcp_server,
        repository_getter=repository_getter,
        claims_getter=claims_getter,
        preview=preview,
    )


def _register_read_only_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    caps_enforcer_getter: Callable[[], TradingCapsEnforcer | None],
    claims_getter: Callable[[], TokenClaims],
) -> None:
    """Register the tools of other modules that only read, and the order preview.

    Args:
        mcp_server: Server that gets the tools.
        repository_getter: Returns the repository, or ``None`` before startup.
        caps_enforcer_getter: Returns the enforcer, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
    """
    register_order_instrument_tools(mcp_server, repository_getter, claims_getter)
    register_market_data_health_tools(
        mcp_server,
        repository_getter=repository_getter,
        claims_getter=claims_getter,
    )
    register_history_tools(
        mcp_server,
        repository_getter=repository_getter,
        claims_getter=claims_getter,
    )
    register_wallet_overview_tool(
        mcp_server,
        repository_getter=repository_getter,
        claims_getter=claims_getter,
    )
    register_futures_keeper_round_tool(
        mcp_server,
        repository_getter=repository_getter,
        claims_getter=claims_getter,
        wallet_resolver=_resolve_target_wallets_for_mcp,
    )
    _register_order_preview_tool(
        mcp_server,
        repository_getter=repository_getter,
        caps_enforcer_getter=caps_enforcer_getter,
        claims_getter=claims_getter,
    )


async def _insert_manual_order_command(
    prepared: _PreparedManualOrder,
    cmd_row: TradeCommandInsertRow,
    caps_guard: Guard,
) -> tuple[int, str]:
    """Insert a manual order command and atomically audit any pending cap exemption."""
    exemption = pending_cap_exemption(caps_guard)
    if exemption is None:
        return await insert_wallet_admitted_command(prepared.repo, cmd_row)
    result = await insert_wallet_admitted_command(prepared.repo, cmd_row, cap_exemption=exemption)
    caps_guard.mark_exemption_audited()
    return result


async def _stored_answer_or(
    prepared: _PreparedManualOrder, refusal: CallToolResult | None
) -> CallToolResult:
    """Answer with the stored outcome when the request's key holds a plan.

    A request refused before its own plan insert may still be a retry of an
    earlier try, so the key decides first. Nothing is written or sent.

    Args:
        prepared: Order that passed every check before the caps.
        refusal: Answer for a key that holds no plan, or ``None`` when the
            key is known to be taken.

    Returns:
        The stored outcome of the first try, or ``refusal``.
    """
    plan = await load_stored_key_plan(prepared.repo, prepared.plan_row["idempotency_key"] or "")
    if plan is None and refusal is not None:
        return refusal
    return stored_key_result(
        plan, user_public_id=prepared.user_public_id, digest=prepared.request_digest
    )


async def _guarded_manual_order(
    prepared: _PreparedManualOrder, attempt: _ManualOrderAttempt
) -> tuple[str, str]:
    """Store the plan and the order command under the caps guard.

    Every cap, limit, halt and permission check runs before the command
    exists; the command row is the only way an order reaches a venue.

    Args:
        prepared: Order that passed every check before the caps.
        attempt: Records the plan once it is stored.

    Returns:
        Public IDs of the stored plan and order command.

    Raises:
        _IdempotencyKeyTakenError: Another plan already holds the key.
        _CommandOutcomeUnknownError: The command insert failed without a caps
            refusal, so the command may exist.
        CapsViolationError: A cap refused the order; no command was stored.
    """
    async with prepared.enforcer.guard(prepared.submission) as caps_guard:
        prepared = _apply_manual_order_quantity(prepared, caps_guard.executable_quantity)
        plan_public_id = await _insert_execution_plan_or_raise_conflict(
            prepared.repo,
            prepared.plan_row,
        )
        attempt.plan_public_id = plan_public_id
        cmd_row = _build_manual_order_command_row(
            prepared,
            plan_public_id,
            submitted_notional_usd=caps_guard.submitted_notional_usd,
        )
        try:
            _cmd_id, command_public_id = await _insert_manual_order_command(
                prepared, cmd_row, caps_guard
            )
        except Exception as exc:
            await _compensate_failed_plan_insert(
                prepared.repo,
                plan_public_id,
                prepared.bus_time,
                exc,
                prepared.tracker,
            )
            if isinstance(exc, CapsViolationError):
                raise
            raise _CommandOutcomeUnknownError(plan_public_id) from exc
    return plan_public_id, command_public_id


async def _submit_prepared_manual_order(
    mcp_server: MCPServer, prepared: _PreparedManualOrder
) -> object:
    """Admit and store a prepared manual order, answering refusals as envelopes.

    See :mod:`snapper.mcp.manual_order_answers` for the answer to a request
    whose idempotency key already holds a plan.

    Args:
        mcp_server: Server whose bound process-factory getter is consulted.
        prepared: Order that passed every check before the caps.

    Returns:
        The accepted order, or a failure envelope.
    """
    trader_refusal = _trader_refusal_for_prepared(mcp_server, prepared)
    if trader_refusal is not None:
        return await _stored_answer_or(prepared, trader_refusal)
    attempt = _ManualOrderAttempt()
    try:
        plan_public_id, command_public_id = await _guarded_manual_order(prepared, attempt)
    except _IdempotencyKeyTakenError:
        return await _stored_answer_or(prepared, None)
    except _CommandOutcomeUnknownError as exc:
        return outcome_unknown_result(exc.plan_public_id, replayed=False)
    except CapsViolationError as exc:
        if attempt.plan_public_id is not None:
            return cap_refusal_result(exc, key_consumed=True)
        return await _stored_answer_or(prepared, cap_refusal_result(exc, key_consumed=False))
    sanitized: dict[str, object] = sanitize_output(
        {
            "plan_public_id": plan_public_id,
            "command_public_id": command_public_id,
            "source_surface": _MCP_SOURCE_SURFACE,
            "inert_flags": list(prepared.inert_flags),
        }
    )
    return sanitized


def register_mcp_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    caps_enforcer_getter: Callable[[], TradingCapsEnforcer | None],
    claims_getter: Callable[[], TokenClaims],
    tracker_getter: Callable[[], SequenceTracker | None] | None = None,
) -> None:
    """Register every MCP tool on the passed-in :class:`MCPServer` server.

    Tools are decorated via :meth:`MCPServer.tool` so the downstream
    Streamable HTTP app dispatches to them automatically. The getter
    pattern allows the sub-app to be constructed before the FastAPI
    lifespan has initialized the repository + enforcer singletons —
    the getters resolve lazily at each tool invocation.

    Args:
        mcp_server: The :class:`MCPServer` instance built in
            ``build_mcp_app()``.
        repository_getter: Zero-arg callable returning the
            :class:`Repository` singleton (or ``None`` pre-lifespan).
        caps_enforcer_getter: Zero-arg callable returning the
            :class:`TradingCapsEnforcer` singleton (or ``None``
            pre-lifespan).
        claims_getter: Zero-arg callable returning the authenticated
            :class:`TokenClaims` from the current MCP call's context.
        tracker_getter: Optional zero-arg callable returning the shared
            :class:`SequenceTracker` (typically ``app.state.rest_tracker``)
            for write tools that emit sequenced rows. ``None`` falls
            back to a per-call :class:`SequenceTracker` instance — fine
            for MCP write paths because each call has its own envelope
            scope and the existing partial-unique idempotency indices
            prevent cross-call collisions.
    """
    _tracker_getter: Callable[[], SequenceTracker | None] = tracker_getter or (lambda: None)
    _register_read_only_tools(
        mcp_server,
        repository_getter=repository_getter,
        caps_enforcer_getter=caps_enforcer_getter,
        claims_getter=claims_getter,
    )

    @mcp_server.tool()
    @_anticipated
    async def list_instruments(exchange: str) -> dict[str, Any]:
        """List native instrument symbols for a venue.

        Args:
            exchange: Canonical exchange name (e.g. ``kraken``,
                ``kraken_futures``). Case-sensitive; matches the
                identifier used throughout the :class:`Repository`.

        Returns:
            Dict with ``exchange`` and a sorted ``instruments`` list
            of native symbol strings. Example::

                {"exchange": "kraken", "instruments": ["BTC-USD", "ETH-USD"]}

        Raises:
            PermissionError: if the caller lacks
                :data:`Permission.READ_MARKET_DATA`.
            RuntimeError: if the repository singleton is not yet
                initialized (lifespan-not-ready).
        """
        return await _list_instruments_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            exchange=exchange,
        )

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=True,
            idempotent_hint=True,
            open_world_hint=True,
        )
    )
    @_anticipated
    async def submit_manual_order(
        exchange: str,
        instrument: str,
        instrument_public_id: str,
        side: str,
        order_type: str,
        quantity: PositiveOrderNumber,
        idempotency_key: IdempotencyKey,
        wallet_public_id: str | None = None,
        price: PositiveOrderNumber | None = None,
        stop_price: PositiveOrderNumber | None = None,
        operator_public_id: str | None = None,
        ai_review_public_id: str | None = None,
        leverage: OrderLeverage | None = None,
        post_only: bool = False,
        reduce_only: bool = False,
    ) -> object:
        """Submit a single manual order — wraps REST ``create_order`` via MCP.

        Caps are evaluated against the caller's
        :class:`UserTradingCaps` row before persistence. Writes are
        tagged ``source_surface="mcp"`` on both the plan decision and
        the trade command for audit parity with REST writes.

        Args:
            exchange: Canonical exchange name.
            instrument: Native venue symbol (e.g. ``BTC-USD``).
            instrument_public_id: UUID7 of the Snapper instrument row.
            side: ``buy`` or ``sell``.
            order_type: One of ``market``, ``limit``, ``stop``
                ``stop_limit``.
            quantity: Positive finite size in the instrument's order quantity
                unit. Spot uses base-asset units; derivatives use their catalog
                quantity unit and increment, which must not be inferred from
                contract size or leverage.
            idempotency_key: Client-supplied uniqueness key; required
                because MCP clients are the most
                likely source of accidental retries.
            wallet_public_id: Optional UUID7 of the wallet the order
                attaches to. When omitted, the caller must have
                exactly one accessible live wallet.
            price: Positive finite limit price. Required for ``limit`` and
                ``stop_limit`` order types.
            stop_price: Positive finite trigger price. Required for ``stop`` and
                ``stop_limit`` order types; persisted on the command
                row so the executor submits the trigger to the venue.
            operator_public_id: Optional operator scope. Omit to
                inherit the caller's primary operator.
            ai_review_public_id: Optional UUID7 of the
                ``ai_reviews`` row that
                AI-approved this trade. When set, a
                :class:`CapsViolationError` raised inside
                :meth:`TradingCapsEnforcer.guard` triggers a
                ``bus.caps_violation_after_ai_approve`` publish so
                :class:`AiReviewService` can re-fanout the rejection
                to the delegate's UI.
            leverage: Optional strict positive int32 margin multiplier persisted on the
                command row and forwarded to the venue by the Kraken
                spot adapter. Omit for unleveraged orders. NOT
                validated against the instrument's
                ``supports_leverage`` / ``max_leverage_*``
                capabilities — the REST create-order route applies no
                such gate, and this tool deliberately mirrors it
                rather than inventing a stricter rule on one surface.
                Trading caps measure full exposure using the catalog's
                payoff and quantity units, independently of leverage or
                collateral. Raising leverage does not reduce the notional
                charged against a cap.
            post_only: Request maker-only placement. Forwarded on Kraken spot
                limit and stop-limit orders and Kraken Futures limit orders.
                Unsupported venue/order-type combinations are refused before
                persistence. Paper discloses that the flag is not enforced.
            reduce_only: Restrict the order to reducing an existing
                position so a close cannot flip into a new opposite
                position. Forwarded on Kraken Futures and Kraken spot margin
                orders. Manual spot orders must also supply leverage;
                unsupported combinations are refused before persistence.
                Paper discloses that the flag is not enforced. Futures
                leverage is an account/symbol preference, not an order field.

        Returns:
            Dict with ``plan_public_id`` (UUID7), ``command_public_id``
            (UUID7), and ``source_surface`` (always ``"mcp"``). A refusal
            returns the envelope ``success: false`` with ``error_code``,
            ``message`` and ``details``; ``details.outcome`` says whether
            the order was ``refused_before_sending`` or its fate is
            ``unknown`` (``send_again: false``; check ``list_orders``
            before any new key). Missing permission,
            ``wallet_out_of_scope``, cap refusals such as
            ``live_halt_unfenced_venue`` and ``idempotency_key_reused``
            all come back this way. A retry with the same idempotency key
            and the same arguments sends nothing and returns the first
            try's stored outcome: its refusal code (a new try needs a new
            key), ``order_already_submitted`` with the
            ``command_public_id`` and its present status, or
            ``order_outcome_unknown``. The same key with other arguments,
            or a key whose first request can't be matched, returns
            ``idempotency_key_reused`` with outcome ``unknown``, because
            the first request with that key may have sent an order.
            The checks of permission, scope, venue, modifiers, instrument,
            tradability and instrument specification come first. When one
            refuses, its answer is ``refused_before_sending`` (or its own
            refusal) only if no plan holds the key, and the stored outcome
            only if the plan is the caller's own and every access check
            passed; otherwise it gives the refusal's reason with outcome
            ``unknown`` and ``send_again: false``.

        Raises:
            ValueError: if order params fail the manual-order rule
                (unknown ``order_type``, ``limit``/``stop_limit``
                without ``price``, ``stop``/``stop_limit`` without
                ``stop_price``, ``market`` WITH ``price`` — the field
                is a limit price per this contract, and on the paper
                venue the fill reference is resolved server-side) —
                same evaluator rule as REST 422.
            RuntimeError: if repository / caps enforcer are not
                initialized yet.
        """
        order = _ManualOrderInput(
            exchange=exchange,
            instrument=instrument,
            instrument_public_id=instrument_public_id,
            side=side,
            order_type=order_type,
            quantity=quantity,
            wallet_public_id=wallet_public_id,
            idempotency_key=idempotency_key,
            price=price,
            stop_price=stop_price,
            operator_public_id=operator_public_id,
            ai_review_public_id=ai_review_public_id,
            leverage=leverage,
            post_only=post_only,
            reduce_only=reduce_only,
        )
        call = _ManualOrderCall(_tracker_getter() or SequenceTracker())
        try:
            prepared = await _prepare_manual_order(
                repository_getter=repository_getter,
                caps_enforcer_getter=caps_enforcer_getter,
                claims_getter=claims_getter,
                order=order,
                call=call,
            )
        except PermissionError as exc:
            return await _early_refusal_answer(
                repository_getter, order, permission_refusal_result(exc), None
            )
        if isinstance(prepared, CallToolResult):
            return await _early_refusal_answer(
                repository_getter, order, prepared, call.user_public_id
            )
        return await _submit_prepared_manual_order(mcp_server, prepared)

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=False,
            open_world_hint=False,
        )
    )
    @_anticipated
    async def submit_ai_review_decision(
        review_id: str,
        decision: str,
        rationale: str | None = None,
    ) -> CallToolResult:
        """AI delegate decision endpoint for a CONSULT request.

        Wraps :meth:`AiReviewService.submit_decision` for the MCP
        transport. ``SUBMIT_AI_REVIEW_DECISION`` is the explicit call
        gate, projected through :func:`is_ai_review_decision_capable`
        so tool visibility and tool execution answer to one predicate
        instead of diverging (visibility already used it; execution
        used ``CREATE_ORDERS``). The permission is necessary but not
        sufficient — the service still requires an active delegate
        lifecycle identity and scope grant.

        Args:
            review_id: UUID7 of the ``ai_reviews`` row the delegate is
                deciding on.
            decision: ``"approve"`` or ``"reject"``. Validated server-
                side against :class:`AiReviewDecisionEnum`; an invalid
                value surfaces as ``error_code="invalid_decision"``.
            rationale: Optional free-text rationale (≤4096 chars per
                the column constraint). Persisted on the
                ``ai_reviews.rationale`` column AND on the audit-event
                ``decision_recorded`` payload.

        Returns:
            :class:`mcp.types.CallToolResult` carrying the canonical
            envelope (``success``, ``error_code``, ``message``,
            ``details``). Idempotent retries (same delegate + same
            decision after a successful resolve) surface as
            ``success=True, error_code="decision_already_recorded"``.

        Raises:
            PermissionError: if the caller lacks
                :data:`Permission.SUBMIT_AI_REVIEW_DECISION` (caught by
                MCPServer and surfaced to the client as a tool error). All
                other failure modes flow through the envelope —
                MCPServer NEVER sees an exception for a known
                :class:`AiReviewDecisionResult` outcome.
        """
        return await _submit_ai_review_decision_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            review_id=review_id,
            decision=decision,
            rationale=rationale,
        )

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=False,
            open_world_hint=False,
        )
    )
    @_anticipated
    async def submit_market_view(
        research_round_public_id: str,
        payload: JsonObject,
    ) -> CallToolResult:
        """Submit a structured market view for one pending research round.

        The payload is validated as :class:`SubmittedMarketView` after the
        permission gate. Sources are inline ``url``, ``title``, and
        ``retrieved_at`` objects. Server-owned identity, lifecycle, trigger,
        and submission-time fields are rejected by the strict payload model.

        Args:
            research_round_public_id: Target pending research-round identifier.
            payload: Strict author-owned market-view JSON object.

        Returns:
            Canonical envelope with ``market_view_public_id`` on success.
        """
        return await _submit_market_view_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            research_round_public_id=research_round_public_id,
            payload=payload,
        )

    @mcp_server.tool()
    @_anticipated
    async def get_latest_research() -> CallToolResult:
        """Return the latest market view eligible at the server clock.

        Returns:
            Canonical envelope whose ``details.market_view`` contains the full
            artifact and ordered inline sources, or ``None`` when no submitted
            view is currently valid.
        """
        return await _get_latest_research_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
        )

    _register_pending_work_tools(
        mcp_server, repository_getter=repository_getter, claims_getter=claims_getter
    )

    @mcp_server.tool()
    @_anticipated
    async def list_orders(
        wallet_public_id: str | None = None,
        status: str | None = None,
        exchange: str | None = None,
        instrument: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> CallToolResult:
        """List orders with optional filters and pagination.

        Args:
            wallet_public_id: Filter to one wallet. Caller must have
                scope; mismatch returns an empty list with
                ``error_code="order_not_found"`` (anti-enumeration: a
                caller cannot tell whether the wallet exists or simply
                isn't theirs). ``None`` returns orders across every wallet the caller
                can see (ADMIN: every wallet; non-admin: every wallet
                reachable through any operator the caller's claims
                hold membership in).
            status: Optional :class:`OrderStatusEnum` member; pushed
                INTO SQL by :meth:`Repository.get_orders`. Invalid
                values are surfaced as
                ``error_code="invalid_argument"``.
            exchange: Native exchange name filter.
            instrument: Native venue symbol filter.
            limit: Max rows. Default 50, clamped to 200. Negative
                values surface as ``invalid_argument``.
            offset: Pagination offset (0-based). Negative values
                surface as ``invalid_argument``.

        Returns:
            Canonical envelope. ``details`` carries ``orders``
            (list of ``OrderRow`` dicts) and ``total_count`` (int —
            cardinality of matching rows BEFORE limit/offset).
        """
        return await _list_orders_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            wallet_public_id=wallet_public_id,
            status=status,
            exchange=exchange,
            instrument=instrument,
            limit=limit,
            offset=offset,
        )

    @mcp_server.tool()
    @_anticipated
    async def get_order_status(command_public_id: str) -> CallToolResult:
        """Fetch full state of a single order by command_public_id.

        Args:
            command_public_id: UUID7 returned by ``submit_manual_order``
                (or any trade-command insert). The lookup is keyed on
                ``trade_commands.public_id``; the ORDER row is reached
                via the command's scoped ``client_order_id`` (echoed
                onto the orders row by the executor), so plan-less
                strategy commands resolve too.

        Returns:
            Canonical envelope. On success ``details`` carries the
            full ``OrderRow`` plus ``execution_history`` (list of
            ``ExecutionRow`` dicts ordered oldest-first). When the
            command exists but the exchange has not ACK'd a row yet,
            the envelope returns ``status="pending_dispatch"`` with
            ``plan_public_id`` populated from the trade-command row
            (synthetic placeholder). ``command_status`` and
            ``last_error`` then say whether the command still waits,
            has expired or is refused, and why. When the command itself is
            unknown OR not in the caller's wallet scope, returns
            ``error_code="order_not_found"`` (anti-enumeration).
        """
        return await _get_order_status_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            command_public_id=command_public_id,
        )

    @mcp_server.tool()
    @_anticipated
    async def list_positions(
        wallet_public_id: str | None = None,
        exchange: str | None = None,
        instrument: str | None = None,
    ) -> CallToolResult:
        """List active positions with optional filters.

        ``realized_pnl`` is cumulative for the ``(instrument, mode, wallet)``
        projection across all closed and open cycles (net of booked quote and
        applicable base execution fees and funding accruals; unpriced
        third-currency fees are excluded). It is not scoped to the currently
        open ``position_cycle_public_id``.

        ``mark_as_of`` is the mark's evidence time. When ``mark_stale`` is true,
        the mark and its unrealized PnL are for display only and must never
        drive trading, risk, or other decisions.

        Args:
            wallet_public_id: Filter to one wallet. Caller must have
                scope; mismatch returns an empty list with
                ``error_code="position_not_found"`` (anti-enumeration:
                a caller cannot tell whether the wallet exists or
                simply isn't theirs). ``None`` returns positions across
                every wallet the caller can see (ADMIN: every wallet;
                non-admin: every wallet reachable through any operator
                the caller's claims hold membership in).
            exchange: Optional native exchange filter, applied
                post-fetch (``Repository.get_positions`` does not push
                exchange into SQL).
            instrument: Optional native venue symbol filter, applied
                post-fetch.

        Returns:
            Canonical envelope. ``details`` carries ``positions``
            (list of ``PositionRow`` dicts with ISO-8601 ``timestamp``)
            and ``count`` (length of the filtered list).
        """
        return await _list_positions_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            wallet_public_id=wallet_public_id,
            exchange=exchange,
            instrument=instrument,
        )

    @mcp_server.tool()
    @_anticipated
    async def list_venue_account_states(
        wallet_public_id: str | None = None,
        exchange: str | None = None,
    ) -> CallToolResult:
        """List truthful venue account and reconciliation states (PnL Phase 4).

        Returns the active per-venue account-truth rows for the
        accessible wallets, each mapped through the fail-closed read
        surface (the EFFECTIVE status is derived over the stored value
        and ``is_authoritative`` is set only when it is exactly
        ``observed``). Loader-detected duplicate active rows corrupt the
        whole account presentation, clear its account payloads, and also
        corrupt its nested ``reconciliation`` object. Otherwise the nested
        object is independently revalidated from its durable lineage.
        Requires ``READ_ACCOUNT_STATE``. An AI delegate holds it only in an
        OAuth login that was approved with ``snapper.account.read``. Every
        other delegate call returns ``error_code="permission_denied"``.

        Args:
            wallet_public_id: Filter to one wallet. Caller must have
                scope; a mismatch returns an empty result with
                ``error_code="account_state_not_found"``
                (anti-enumeration: a caller cannot tell whether the
                wallet exists or simply isn't theirs). ``None`` returns
                states across every wallet the caller can see (ADMIN:
                every wallet, an unfiltered scan mirroring
                ``list_positions``; non-admin: every wallet reachable
                through any operator the caller's claims hold membership
                in — a non-admin with no accessible wallet resolves to an
                empty result).
            exchange: Optional native exchange filter, applied post-fetch.

        Returns:
            Canonical envelope. ``details`` carries ``account_states``
            (list of ``PortfolioAccountState`` dicts) and ``count``.
            Consumers must trust each account and reconciliation object's
            ``effective_status`` and ``is_authoritative`` fields, not their
            raw stored statuses.
        """
        return await _list_venue_account_states_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            wallet_public_id=wallet_public_id,
            exchange=exchange,
        )

    @mcp_server.tool()
    @_anticipated
    async def get_position_cycle(cycle_public_id: str) -> CallToolResult:
        """Fetch a position cycle by its public_id.

        Position cycles are Snapper's canonical "open→close lifetime"
        record for a position on a given (instrument, exchange, mode,
        wallet) shard. A position can have multiple cycles
        (open→reduce→close→reopen→close); use this tool for the full
        lifecycle audit trail.

        Args:
            cycle_public_id: UUID7 of the position cycle.

        Returns:
            Canonical envelope. On success ``details`` carries the
            full ``PositionCycleRow`` (datetime fields ISO-8601
            stringified). When the cycle is unknown OR not in the
            caller's wallet scope, returns
            ``error_code="position_cycle_not_found"`` (anti-enumeration).
        """
        return await _get_position_cycle_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            cycle_public_id=cycle_public_id,
        )

    @mcp_server.tool()
    @_anticipated
    async def get_ai_review_aftermath(review_public_id: str) -> CallToolResult:
        """Return what happened after a terminal AI review was created.

        This tool is read-only. It never reopens or updates the review and
        emits no audit event. It resolves activity by the review's immutable
        wallet and instrument keys over the inclusive ``[created_at, as_of]``
        window, using one temporal anchor for every bitemporal read.

        Position snapshots carry ``mark_as_of``, the mark's evidence time.
        When ``mark_stale`` is true, the mark and its unrealized PnL are for
        display only and must never drive trading, risk, or other decisions.

        Args:
            review_public_id: Public identifier of the terminal AI review.

        Returns:
            Canonical envelope whose ``details.aftermath`` contains the full
            terminal review row, window anchors, orders, executions, explicit
            position-cycle transitions, and current position snapshots. An
            unknown or out-of-scope identifier returns ``review_not_found``;
            a pending review returns ``review_not_terminal``.
        """
        return await _get_ai_review_aftermath_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            review_public_id=review_public_id,
        )

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=True,
            idempotent_hint=True,
            open_world_hint=True,
        )
    )
    @_anticipated
    async def cancel_order(
        plan_public_id: str,
        idempotency_key: str,
    ) -> CallToolResult:
        """Cancel an active execution plan.

        WRITE operation. Wraps :class:`PlansCancelService` for the MCP
        transport so callers reuse the same cancel-by-plan-public-id
        algorithm REST goes through, without HTTP/CSRF coupling. Same
        ``idempotency_key`` on retries returns the current plan state
        without re-executing the cancel; a different key targeting a
        plan that has already claimed one surfaces as
        ``error_code="idempotency_key_conflict"``.

        Args:
            plan_public_id: UUID7 of the execution plan. NOT the
                command_public_id — execution plans hold the cancel
                lifecycle state. Multi-child plans (bracket orders,
                trailing stops) cancel their entire plan tree
                atomically through the existing executor flow.
            idempotency_key: Caller-generated dedup key. Generate ONCE
                per cancel intent; reuse unchanged on retries (UUID4/7
                convention). Must be non-empty.

        Returns:
            Canonical envelope. On success ``details`` carries the
            updated ``ExecutionPlanRow`` (datetime fields ISO-8601
            stringified). Failure paths surface as one of:
            ``order_not_found`` (plan missing OR caller out of scope —
            anti-enumeration collapse), ``already_terminal`` (plan in a
            terminal status), ``cancel_in_progress`` (plan already in
            ``cancel_requested`` with a different key),
            ``idempotency_key_conflict`` (different key claimed first),
            ``caps_violation``, or ``service_unavailable`` (lifespan
            not ready / cancel command emit failed).
        """
        return await _cancel_order_tool(
            repository_getter=repository_getter,
            caps_enforcer_getter=caps_enforcer_getter,
            claims_getter=claims_getter,
            tracker_getter=_tracker_getter,
            plan_public_id=plan_public_id,
            idempotency_key=idempotency_key,
        )

    @mcp_server.tool()
    @_anticipated
    async def get_ohlcv(
        exchange: str,
        instrument: str,
        timeframe: str,
        since: str | None = None,
        until: str | None = None,
        limit: int = 200,
    ) -> CallToolResult:
        """Fetch OHLCV candles for a venue + instrument.

        Two query modes:

        - **Range** — both ``since`` and ``until`` supplied. Returns
          every candle whose ``open_at`` falls inside the closed
          window, in ASC chronological order, up to ``limit``.
        - **Latest-as-of** — both ``since`` and ``until`` ``None``.
          Returns the most recent ``limit`` candles in DESC order.

        Mixed modes (only one of ``since`` / ``until`` supplied) are
        rejected with ``error_code="invalid_argument"`` because the
        repository's range scan demands both bounds.

        Args:
            exchange: Canonical exchange name (e.g. ``kraken``,
                ``kraken_equities``).
            instrument: Native venue symbol (e.g. ``BTC-USD``).
            timeframe: One of ``"1m"``, ``"5m"``, ``"15m"``, ``"1h"``,
                ``"4h"``, ``"1d"``. Other values surface as
                ``invalid_argument``.
            since: Optional ISO 8601 UTC timestamp string. Bare Unix
                integer strings (e.g. ``"1745000000"``) are rejected.
            until: Optional ISO 8601 UTC timestamp string. If
                supplied, ``since`` must also be supplied.
            limit: Maximum candles. Default 200, clamped to
                ``_OHLCV_LIMIT_CAP`` (1000). Negative values surface
                as ``invalid_argument``.

        Returns:
            Canonical envelope. ``details`` carries ``candles``
            (list of ``[open_at_iso, open, high, low, close, volume]``
            tuples) and ``mode`` (``"range"`` / ``"latest_as_of"``).
            Market-data is public — ``READ_MARKET_DATA`` is the only
            permission gate; no wallet scope filter applies.
        """
        return await _get_ohlcv_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            exchange=exchange,
            instrument=instrument,
            timeframe=timeframe,
            since=since,
            until=until,
            limit=limit,
        )

    @mcp_server.tool()
    @_anticipated
    async def list_recent_signals(
        since: str,
        instrument: str | None = None,
        strategy: str | None = None,
        exchange: str | None = None,
        wallet_public_id: str | None = None,
        limit: int = 50,
    ) -> CallToolResult:
        """List recent strategy signals fired after a watermark.

        Args:
            since: REQUIRED ISO 8601 UTC timestamp string. Filters to
                signals fired strictly after this watermark. Bare
                Unix integer strings rejected. Recommended ≤24h
                window for tractable response sizes.
            instrument: Optional native venue symbol filter.
            strategy: Optional strategy-name filter.
            exchange: Optional canonical exchange filter.
            wallet_public_id: Optional wallet filter. Caller must
                have scope; mismatch returns the structured
                ``signal_not_found`` envelope (anti-enumeration —
                callers cannot tell whether the wallet exists or
                simply isn't theirs). ``None`` returns signals across
                every wallet the caller can see.
            limit: Maximum rows. Default 50, clamped to
                ``_LIST_SIGNALS_LIMIT_CAP`` (200). Negative values
                surface as ``invalid_argument``.

        Returns:
            Canonical envelope. ``details`` carries ``signals``
            (list of ``SignalRow`` dicts ordered by ``fired_at``
            descending) and ``count`` (length of the returned list).
        """
        return await _list_recent_signals_tool(
            repository_getter=repository_getter,
            claims_getter=claims_getter,
            since=since,
            instrument=instrument,
            strategy=strategy,
            exchange=exchange,
            wallet_public_id=wallet_public_id,
            limit=limit,
        )

    install_argument_reading(mcp_server)
