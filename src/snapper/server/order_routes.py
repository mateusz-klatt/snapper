"""REST API routes for manual order creation and cancellation.

Provides POST /api/orders for creating manual_once execution plans
that emit a single TradeCommand through the existing executor pipeline.
Cancel operations transition the plan status via SCD2.

All mutations require CREATE_ORDERS or CANCEL_ORDERS permissions
and are scoped to the caller's accessible wallets.
"""

import datetime as dt
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Annotated
from typing import Any
from typing import Never
from typing import cast
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Request
from fastapi import status
from loguru import logger
from sqlalchemy.exc import IntegrityError

from snapper.api.schemas.orders import CancelOrderCommand
from snapper.api.schemas.orders import CreateOrderBody
from snapper.api.schemas.orders import CreateOrderCommand
from snapper.api.schemas.orders import ExecutionPlanResponse
from snapper.application.ai_review.citation import AiReviewCitationError
from snapper.application.ai_review.citation import validate_ai_review_citation
from snapper.application.engine.service import compute_shard_key
from snapper.application.plans.cancel_service import PlanAlreadyTerminalError
from snapper.application.plans.cancel_service import PlanCancelEmitError
from snapper.application.plans.cancel_service import PlanCancelIdempotencyKeyMismatchError
from snapper.application.plans.cancel_service import PlanCancelInProgressError
from snapper.application.plans.cancel_service import PlanConcurrentChangeError
from snapper.application.plans.cancel_service import PlanNotFoundError
from snapper.application.plans.cancel_service import PlanPostCancelReloadError
from snapper.application.plans.cancel_service import PlansCancelService
from snapper.application.plans.cancel_service import PlanScopeError
from snapper.application.plans.manual_once import ManualOnceEvaluator
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.caps_enforcer import pending_cap_exemption
from snapper.application.trade.execution_modifiers import inert_flags
from snapper.application.trade.execution_modifiers import modifier_refusal
from snapper.application.trade.execution_venue import ExecutionVenueError
from snapper.application.trade.execution_venue import resolve_execution_venue
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.order_terms import ManualOrderTerms
from snapper.application.trade.order_terms import manual_order_execution_refusal
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.candle_price import candle_evidence_timestamp
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import RecoveryOrderTerms
from snapper.core.numeric import is_positive_finite
from snapper.core.types import AllExchange
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionMode
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.wallet_resolution import WalletAmbiguousError
from snapper.core.wallet_resolution import WalletUnresolvedError
from snapper.core.wallet_resolution import resolve_wallet_or_default
from snapper.data.execution_plan_conflicts import execution_plan_idempotency_key_exists
from snapper.data.execution_plan_conflicts import idempotency_key_reused_detail
from snapper.data.execution_plan_conflicts import is_execution_plan_idempotency_conflict
from snapper.data.repository import Repository
from snapper.data.repository_types import ActiveCandlePriceRow
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionPlanData
from snapper.server._capability_guard import require_tradable
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.dependencies import get_repository_dependency
from snapper.server.futures_keeper_round_routes import router as futures_keeper_round_router
from snapper.server.json_body import json_body
from snapper.server.json_body import openapi_schema
from snapper.server.scoping import resolve_tradable_wallets
from snapper.server.unplaced_order_routes import router as unplaced_order_router

_REST_STREAM = "rest.orders"
_EVALUATOR = ManualOnceEvaluator()
_ORDER_VALIDATION_RESPONSE: dict[int | str, dict[str, Any]] = {
    422: {"description": "Order request validation failed"}
}

router = APIRouter(prefix="/orders", tags=["orders"])
router.include_router(unplaced_order_router)
router.include_router(futures_keeper_round_router)


@dataclass(frozen=True)
class OrderRouteContext:
    """Common request-scoped timestamps and sequence metadata."""

    tracker: SequenceTracker
    now: datetime
    bus_time: datetime
    session_id: str


def _plan_to_data(plan: ExecutionPlanRow) -> ExecutionPlanData:
    """Build an ExecutionPlanData from a plan row dict.

    Args:
        plan: ExecutionPlanRow dict from repository.

    Returns:
        ExecutionPlanData with only the schema-declared fields.
    """
    return ExecutionPlanData(
        type="execution_plan",
        public_id=plan["public_id"],
        timestamp=plan["timestamp"],
        session_id=plan["session_id"],
        sequence_id=plan["sequence_id"],
        plan_type=plan["plan_type"],
        status=plan["status"],
        instrument_public_id=plan["instrument_public_id"],
        exchange=plan["exchange"],
        mode=plan["mode"],
        side=plan["side"],
        total_quantity=plan["total_quantity"],
        filled_quantity=plan["filled_quantity"],
        created_at=plan["created_at"],
        created_via=plan["created_via"],
        wallet_public_id=plan["wallet_public_id"],
        operator_public_id=plan["operator_public_id"],
        params=cast(dict[str, object], plan["params"]),
        position_cycle_public_id=plan.get("position_cycle_public_id"),
        parent_plan_public_id=plan.get("parent_plan_public_id"),
        last_error=plan["last_error"],
        idempotency_key=plan["idempotency_key"],
    )


async def _validate_create_order_ai_review_citation(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    body: CreateOrderBody,
    wallet_public_id: str,
    resolved_instrument_public_id: str,
) -> None:
    """Gate ``ai_review_public_id`` citations.

    No-op when ``body.ai_review_public_id`` is None (the default for
    every non-AI-mediated manual order). When set, delegates to
    :func:`validate_ai_review_citation`; an :class:`AiReviewCitationError`
    becomes HTTP 403 so the caller cannot use a forged citation to
    trigger ``bus.caps_violation_after_ai_approve`` fanout to other
    delegates' UIs.

    The instrument passed is the one the ROUTE resolved from
    ``(native_symbol, exchange)``, never ``body.instrument_public_id``. A
    caller-supplied identity is an assertion, and binding an approval to an
    assertion the same caller controls would bind nothing at all.

    Args:
        repo: Repository handle used for the row fetch.
        principal: Authenticated caller, for the owner check.
        body: The manual-order submission carrying the citation.
        wallet_public_id: Wallet the route resolved for this submission.
        resolved_instrument_public_id: Instrument the route resolved
            server-side for this submission.
    """
    if body.ai_review_public_id is None:
        return
    try:
        await validate_ai_review_citation(
            repo,
            ai_review_public_id=body.ai_review_public_id,
            expected_user_public_id=principal.user_public_id or principal.username,
            expected_wallet_public_id=wallet_public_id,
            expected_instrument_public_id=resolved_instrument_public_id,
        )
    except AiReviewCitationError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


def _build_order_route_context(tracker: SequenceTracker) -> OrderRouteContext:
    """Build shared per-request timing and sequencing metadata."""
    now = datetime.now(UTC)
    return OrderRouteContext(
        tracker=tracker,
        now=now,
        bus_time=dt.datetime.now(dt.UTC),
        session_id=tracker.session_id,
    )


def _build_cancel_plan_response(
    plan: ExecutionPlanRow,
    route_context: OrderRouteContext,
) -> ExecutionPlanResponse:
    """Build the REST response envelope for a cancelled manual order plan."""
    return ExecutionPlanResponse(
        session_id=route_context.session_id,
        sequence_id=route_context.tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=route_context.bus_time,
        payload=_plan_to_data(plan),
    )


def _wallet_resolution_error_detail(candidate_count: int) -> str:
    """Return the REST detail for strict wallet autolookup failures."""
    return f"specify wallet_public_id; {candidate_count} wallets accessible"


def _is_blank_wallet_public_id(wallet_public_id: str | None) -> bool:
    """Return whether a present wallet ID is blank or whitespace."""
    return wallet_public_id is not None and wallet_public_id.strip() == ""


async def _resolve_create_order_wallet(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    body: CreateOrderBody,
) -> str:
    """Resolve and scope-check the wallet for a create-order request."""
    if _is_blank_wallet_public_id(body.wallet_public_id):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="wallet_public_id must not be blank",
        )
    if body.wallet_public_id is None and body.mode == ExecutionModeEnum.LIVE.value:
        if not principal.operator_public_ids:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=_wallet_resolution_error_detail(0),
            )
    try:
        wallet_public_id = await resolve_wallet_or_default(
            repo,
            explicit_wallet_public_id=body.wallet_public_id,
            operator_public_ids=principal.operator_public_ids,
            mode=body.mode,
        )
    except (WalletAmbiguousError, WalletUnresolvedError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=_wallet_resolution_error_detail(len(exc.candidates)),
        ) from exc
    await resolve_tradable_wallets(
        principal=principal,
        repo=repo,
        wallet_public_id=wallet_public_id,
    )
    return wallet_public_id


def _require_paper_mode_for_paper_exchange(body: CreateOrderBody) -> None:
    """Reject ``exchange='paper'`` requests that are not ``mode='paper'``.

    A pure-literal check needing no lookups, so the route runs it FIRST
    — before the capability guard and instrument resolution — otherwise
    a cold database without a paper Instrument row would 422 on
    ``unknown_instrument`` and the promised 400 would be unreachable.

    Args:
        body: Create-order request payload.

    Raises:
        HTTPException: 400 ``paper_exchange_requires_paper_mode``.
    """
    if body.exchange == ExchangeEnum.PAPER.value and body.mode != ExecutionModeEnum.PAPER.value:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "error_code": "paper_exchange_requires_paper_mode",
                "exchange": body.exchange,
                "mode": body.mode,
                "reason": "exchange='paper' orders must set mode='paper'",
            },
        )


async def _resolve_execution_venue(
    *,
    repo: Repository,
    body: CreateOrderBody,
    wallet_public_id: str,
    as_of: datetime,
) -> str:
    """Validate the order against the venue, and derive where it will execute.

    Also refuses execution modifiers the resolved venue's client would drop. It
    belongs here rather than in the route body because it answers the same
    question as the routing matrix — can this order run on this venue at all —
    and because both answers need the venue AFTER routing, not the one the
    caller asked for.

    Enforces the paper-routing matrix so a manual order can never be
    dispatched onto a topic no executor consumes (the pre-fix behaviour:
    ``exchange=kraken`` + ``mode=paper`` published to
    ``orders.commands.kraken.*`` where the paper executor never listens
    and live executors drop the foreign wallet — a silent, forever-active
    plan). Rules:

    - ``exchange='paper'`` requires ``mode='paper'`` (never coerced;
      enforced first by :func:`_require_paper_mode_for_paper_exchange`
      at the top of the route, before any lookup-dependent guard).
    - The resolved wallet's ``is_paper`` flag must equal
      ``mode == 'paper'`` — paper orders need a paper wallet, live
      orders a live wallet.
    - ``mode='paper'`` remaps the execution venue to ``'paper'``; the
      request exchange remains the market-data source (validated by the
      capability guard and preserved in plan params as
      ``source_exchange``).
    - The wallet must hold an active credential row for the effective
      venue — per-wallet executors are spawned from credential rows, so
      a missing credential means no consumer exists for the command.

    Args:
        repo: Repository for wallet and credential lookups.
        body: Create-order request payload.
        wallet_public_id: Already scope-checked target wallet.
        as_of: Bus time for the temporal queries.

    Returns:
        The effective execution exchange for the plan and command rows.

    Raises:
        HTTPException: 400 on any matrix violation, with a structured
            ``error_code`` detail.
    """
    try:
        execution_exchange = await resolve_execution_venue(
            repo,
            body.exchange,
            ExecutionModeEnum(body.mode),
            wallet_public_id,
            as_of,
        )
    except ExecutionVenueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"error_code": exc.error_code, **exc.details},
        ) from exc
    _refuse_unsupported_modifiers(body, execution_exchange)
    return execution_exchange


_PAPER_CANDLE_MAX_AGE = timedelta(seconds=120)


async def _resolve_paper_reference_price(
    *,
    repo: Repository,
    body: CreateOrderBody,
    instrument_public_id: str,
    as_of: datetime,
) -> float:
    """Resolve the fill reference price for a manual paper MARKET order.

    The simulator needs a positive reference close. Use the newest source
    venue 1m candle, including provisional bars, within the 120-second window.

    Args:
        repo: Repository for candle lookups.
        body: Create-order request with source exchange and instrument.
        instrument_public_id: Resolved request instrument, including paper mirrors.
        as_of: Bus time for the temporal queries.

    Returns:
        A positive finite reference price.

    Raises:
        HTTPException: 400 when no fresh positive price exists.
    """
    candle = await _load_paper_reference_candle(repo, body, instrument_public_id, as_of)
    if candle is not None:
        evidence_at = candle_evidence_timestamp(candle["open_at"], as_of)
        fresh = (
            timedelta(0) <= as_of - candle["timestamp"] <= _PAPER_CANDLE_MAX_AGE
            and timedelta(0) <= as_of - evidence_at <= _PAPER_CANDLE_MAX_AGE
        )
        if fresh and is_positive_finite(candle["close"]):
            return candle["close"]
    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail={
            "error_code": "no_reference_price",
            "instrument": body.instrument,
            "exchange": body.exchange,
            "reason": (
                "no fresh 1m candle close within 120s on the source exchange; "
                "a paper market order cannot be priced"
            ),
        },
    )


async def _load_paper_reference_candle(
    repo: Repository, body: CreateOrderBody, instrument_public_id: str, as_of: datetime
) -> ActiveCandlePriceRow | CandleRow | None:
    """Read the mapped source candle for paper mirrors and preserve other venue reads."""
    if body.exchange == ExchangeEnum.PAPER.value:
        source = await repo.resolve_source_instrument_public_id(instrument_public_id)
        if not source["mapped"]:
            return None
        return await repo.get_active_latest_1m_candle_price(source["valuation_public_id"])
    candles = await repo.get_candles(
        instrument=body.instrument,
        timeframe="1m",
        start=None,
        end=None,
        exchange=cast(AllExchange, body.exchange),
        as_of=as_of,
        limit=1,
        order="desc",
    )
    return candles[0] if candles else None


def _refuse_unsupported_modifiers(body: CreateOrderBody, execution_exchange: str) -> None:
    """Refuse a submit whose execution modifiers would not reach the venue.

    Shares its decision with the MCP surface through
    :func:`snapper.application.trade.execution_modifiers.modifier_refusal`, so an
    order can never be refused for an autonomous agent and accepted for a human.
    Only the wire shape differs — a 400 with a structured ``detail`` here, the
    canonical envelope there.

    Automated producers share the same venue/leverage rule via
    :func:`snapper.application.trade.execution_modifiers.venue_supports_reduce_only`,
    and ``KrakenExchangeClient`` enforces the Kraken Spot margin precondition
    pre-send as defense-in-depth.

    Args:
        body: Validated create-order request payload.
        execution_exchange: Effective execution venue after routing.

    Raises:
        HTTPException: 400 with the shared ``error_code`` when a requested
            modifier would be dropped instead of reaching the exchange.
    """
    refusal = modifier_refusal(
        execution_exchange,
        order_type=body.order_type,
        leverage=body.leverage,
        post_only=body.post_only,
        reduce_only=body.reduce_only,
    )
    if refusal is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "error_code": refusal.error_code,
                "reason": refusal.message,
                **refusal.details,
            },
        )


async def _create_order_command_price(
    repo: Repository,
    body: CreateOrderBody,
    execution_exchange: str,
    instrument_public_id: str,
    as_of: datetime,
) -> float | None:
    """Resolve the price used to persist a live or paper manual order.

    Args:
        repo: Repository supplying paper market reference prices.
        body: Validated manual-order payload.
        execution_exchange: Actual venue selected by wallet routing.
        instrument_public_id: Resolved request instrument identity.
        as_of: Reference-price evaluation time.

    Returns:
        The supplied price, or a fresh reference price for paper market orders.
    """
    if execution_exchange == ExchangeEnum.PAPER.value and body.order_type == "market":
        return await _resolve_paper_reference_price(
            repo=repo,
            body=body,
            instrument_public_id=instrument_public_id,
            as_of=as_of,
        )
    return body.price


async def _refuse_unsupported_order_terms(
    repo: Repository,
    body: CreateOrderBody,
    execution_exchange: str,
    instrument_public_id: str,
    as_of: datetime,
) -> None:
    """Apply the same product and catalog admission rules as MCP.

    Args:
        repo: Repository supplying exact instrument sizing evidence.
        body: Validated manual-order request.
        execution_exchange: Actual venue after resolving the selected wallet.
        instrument_public_id: UUID resolved from the native symbol and venue.
        as_of: Shared catalog evaluation time.

    Raises:
        HTTPException: When product accounting or order terms are unsupported.
    """
    refusal = await manual_order_execution_refusal(
        repo,
        ManualOrderTerms(
            exchange=execution_exchange,
            instrument=body.instrument,
            instrument_public_id=instrument_public_id,
            order_type=body.order_type,
            quantity=Decimal(str(body.quantity)),
            price=Decimal(str(body.price)) if body.price is not None else None,
            stop_price=Decimal(str(body.stop_price)) if body.stop_price is not None else None,
            leverage=body.leverage,
            reduce_only=body.reduce_only,
            source_exchange=body.exchange,
        ),
        as_of,
    )
    if refusal is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "error_code": refusal.error_code,
                "reason": refusal.message,
                **refusal.details,
            },
        )


def _build_create_order_plan_params(
    *,
    body: CreateOrderBody,
    client_order_id: str,
    execution_exchange: str,
    command_price: float | None,
) -> JsonObject:
    """Build persisted parameters for a manual order plan.

    Args:
        body: Validated create-order request payload.
        client_order_id: Generated client order identifier.
        execution_exchange: Effective execution venue after routing.
        command_price: Explicit or paper reference price for the command.

    Returns:
        JSON-compatible execution-plan parameters.
    """
    plan_params: JsonObject = {
        "order_type": body.order_type,
        "side": body.side,
        "time_in_force": body.time_in_force,
        "post_only": body.post_only,
        "child_client_order_id": client_order_id,
        "native_instrument": body.instrument,
    }
    if execution_exchange != body.exchange:
        plan_params["source_exchange"] = body.exchange
    if command_price is not None and body.price is None:
        plan_params["reference_price"] = command_price
    if body.price is not None:
        plan_params["price"] = body.price
    if body.stop_price is not None:
        plan_params["stop_price"] = body.stop_price
    if body.leverage is not None:
        plan_params["leverage"] = body.leverage
    if execution_exchange == ExchangeEnum.PAPER:
        plan_params["reduce_only"] = body.reduce_only
        plan_params["inert_flags"] = [
            *inert_flags(
                execution_exchange,
                leverage=body.leverage,
                post_only=body.post_only,
                reduce_only=body.reduce_only,
            )
        ]
    return plan_params


async def _resolve_admitted_order_shard_key(
    *,
    request: Request,
    repo: Repository,
    body: CreateOrderBody,
    execution_exchange: str,
    wallet_public_id: str,
) -> str:
    """Compute the order shard key and reject immediately if the local trader refuses it.

    When the in-process :class:`ProcessLauncherService` hosts a running
    ``TraderCoordinator`` that owns this shard and refuses new orders until a
    restart, first check whether ``body.idempotency_key`` already produced a
    current execution plan so a retry after a lost reply reports HTTP 409
    ``idempotency_key_reused`` instead of falsely claiming no plan was stored.
    Otherwise raise HTTP 422 before creating any execution plan or trade
    command so the caller receives the exact cause immediately instead of
    waiting for outbox expiry.

    Args:
        request: FastAPI request whose ``app.state`` may hold ``process_factory``.
        repo: Repository used to check for an existing plan on refusal.
        body: Parsed order creation payload.
        execution_exchange: Resolved execution venue of the order.
        wallet_public_id: Resolved wallet public ID.

    Returns:
        The computed shard key when no local refusal applies.

    Raises:
        HTTPException: 409 with ``error_code="idempotency_key_reused"`` when the
            local trader refuses orders and a current execution plan already
            carries ``body.idempotency_key``; otherwise 422 with
            ``error_code="trader_refusing_orders"``.
    """
    shard_key = compute_shard_key(
        instrument=body.instrument,
        exchange=cast(OrderExchange, execution_exchange),
        mode=cast(ExecutionMode, body.mode),
        wallet_public_id=wallet_public_id,
        strategy_tag=None,
    )
    process_factory = getattr(request.app.state, "process_factory", None)
    if isinstance(process_factory, ProcessLauncherService):
        reason = process_factory.get_trader_order_refusal(
            exchange=execution_exchange,
            instrument=body.instrument,
            shard_key=shard_key,
            order=RecoveryOrderTerms(
                exchange=execution_exchange,
                mode=body.mode,
                instrument=body.instrument,
                side=body.side,
                leverage=body.leverage,
                reduce_only=body.reduce_only,
                wallet_public_id=wallet_public_id,
            ),
        )
        if reason is not None:
            if await execution_plan_idempotency_key_exists(repo, body.idempotency_key):
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=idempotency_key_reused_detail(),
                )
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail={
                    "error_code": "trader_refusing_orders",
                    "exchange": execution_exchange,
                    "instrument": body.instrument,
                    "reason": reason,
                },
            )
    return shard_key


@router.post(
    "",
    openapi_extra=openapi_schema(CreateOrderCommand),
    responses=_ORDER_VALIDATION_RESPONSE,
)
async def create_order(
    request: Request,
    principal: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.CREATE_ORDERS)),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    command: Annotated[CreateOrderCommand, Depends(json_body(CreateOrderCommand))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    caps_enforcer: Annotated[TradingCapsEnforcer, Depends(get_caps_enforcer_dependency)],
) -> ExecutionPlanResponse:
    """Create a manual order via a manual_once execution plan.

    Creates the plan with status=pending and activates it before inserting
    the dispatchable TradeCommand. A fill or local expiry can then transition
    the plan without a later activation overwriting the terminal status.
    On command insert failure the plan is marked failed.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        principal: Authenticated caller holding CREATE_ORDERS.
        _csrf: CSRF token validation.
        command: Create order command envelope.
        repo: Repository dependency.
        caps_enforcer: Per-user :class:`TradingCapsEnforcer`
            injected by :func:`get_caps_enforcer_dependency`
            wraps the TradeCommand insert with
            :meth:`guard` so the caller's caps
            (quantity, open orders, daily USD notional) are
            evaluated before persistence.

    Returns:
        ExecutionPlanResponse wrapping the newly-created plan.

    Raises:
        HTTPException: 422 if params invalid, 403 if wallet not accessible
            409 with error_code idempotency_key_reused only when the
            ``uq_ep_idempotency_key`` index rejects the insert, 400 on a mode/wallet/
            exchange consistency violation (see
            :func:`_resolve_execution_venue`).
    """
    tracker: SequenceTracker = request.app.state.rest_tracker
    body = command.payload
    now = datetime.now(UTC)

    _require_paper_mode_for_paper_exchange(body)

    try:
        _EVALUATOR.validate_params(
            {
                "order_type": body.order_type,
                "side": body.side,
                "quantity": body.quantity,
                "leverage": body.leverage,
                "price": body.price,
                "stop_price": body.stop_price,
            }
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    await require_tradable(repo, body.instrument, body.exchange, as_of=now)

    resolved_instrument_public_id = await repo.get_instrument_public_id_by_symbol(
        native_symbol=body.instrument,
        exchange=body.exchange,
        as_of=now,
    )
    if resolved_instrument_public_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "error_code": "unknown_instrument",
                "symbol": body.instrument,
                "exchange": body.exchange,
                "reason": (
                    "no active Instrument row resolves for this "
                    "(symbol, exchange) pair; the capability guard accepted "
                    "the symbol but Snapper cannot identify the instrument "
                    "record to persist against"
                ),
            },
        )

    wallet_public_id = await _resolve_create_order_wallet(
        repo=repo,
        principal=principal,
        body=body,
    )

    execution_exchange = await _resolve_execution_venue(
        repo=repo,
        body=body,
        wallet_public_id=wallet_public_id,
        as_of=now,
    )

    await _refuse_unsupported_order_terms(
        repo, body, execution_exchange, resolved_instrument_public_id, now
    )

    command_price = await _create_order_command_price(
        repo, body, execution_exchange, resolved_instrument_public_id, now
    )

    await _validate_create_order_ai_review_citation(
        repo=repo,
        principal=principal,
        body=body,
        wallet_public_id=wallet_public_id,
        resolved_instrument_public_id=resolved_instrument_public_id,
    )

    shard_key = await _resolve_admitted_order_shard_key(
        request=request,
        repo=repo,
        body=body,
        execution_exchange=execution_exchange,
        wallet_public_id=wallet_public_id,
    )
    sid = tracker.session_id
    seq = tracker.next_sequence(_REST_STREAM)
    ts = dt.datetime.now(dt.UTC)
    pid = str(uuid7())
    user_pid = principal.user_public_id or principal.username

    client_order_id = str(uuid7())
    plan_params = _build_create_order_plan_params(
        body=body,
        client_order_id=client_order_id,
        execution_exchange=execution_exchange,
        command_price=command_price,
    )

    submission = TradeCommandSubmission(
        user_public_id=principal.user_public_id,
        operator_public_id=body.operator_public_id,
        wallet_public_id=wallet_public_id,
        instrument_public_id=resolved_instrument_public_id,
        command_type="create",
        side=body.side,
        order_type=body.order_type,
        quantity=Decimal(str(body.quantity)),
        price=Decimal(str(command_price)) if command_price is not None else None,
        source_surface="rest",
        idempotency_key=body.idempotency_key,
        execution_exchange=execution_exchange,
        round_to_lot=True,
        leverage=body.leverage,
        reduce_only=body.reduce_only,
        ai_review_public_id=body.ai_review_public_id,
        client_order_id=client_order_id,
    )
    plan_public_id: str | None = None
    try:
        async with caps_enforcer.guard(submission) as caps_guard:
            try:
                plan_row: ExecutionPlanInsertRow = {
                    "plan_type": "manual_once",
                    "created_by_user_id": user_pid,
                    "created_via": "api",
                    "instrument_public_id": resolved_instrument_public_id,
                    "exchange": execution_exchange,
                    "mode": body.mode,
                    "shard_key": shard_key,
                    "wallet_public_id": wallet_public_id,
                    "operator_public_id": body.operator_public_id,
                    "total_quantity": caps_guard.executable_quantity or body.quantity,
                    "side": body.side,
                    "params": plan_params,
                    "status": "pending",
                    "created_at": now,
                    "idempotency_key": body.idempotency_key,
                    "session_id": sid,
                    "sequence_id": seq,
                    "timestamp": ts,
                }
                _plan_id, plan_public_id = await repo.insert_execution_plan(plan_row)
            except Exception as exc:
                if isinstance(exc, IntegrityError) and is_execution_plan_idempotency_conflict(exc):
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=idempotency_key_reused_detail(),
                    ) from exc
                logger.error("Failed to create execution plan: {}", exc)
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail="Failed to create order",
                ) from exc

            await repo.update_execution_plan_status(
                public_id=plan_public_id,
                new_status="active",
                bus_time=ts,
                session_id=sid,
                sequence_id=tracker.next_sequence(_REST_STREAM),
                started_at=now,
            )
            cmd_seq = tracker.next_sequence(_REST_STREAM)
            try:
                cmd_row: TradeCommandInsertRow = {
                    "command_type": "create",
                    "shard_key": shard_key,
                    "exchange": execution_exchange,
                    "instrument": body.instrument,
                    "mode": body.mode,
                    "strategy_id": "manual",
                    "client_order_id": client_order_id,
                    "venue_client_id": client_order_id,
                    "side": body.side,
                    "order_type": body.order_type,
                    "quantity": caps_guard.executable_quantity or body.quantity,
                    "price": command_price,
                    "stop_price": body.stop_price,
                    "leverage": body.leverage,
                    "reduce_only": body.reduce_only,
                    "post_only": body.post_only,
                    "status": TradeCommandStatusEnum.CREATED,
                    "created_at": now,
                    "correlation_id": plan_public_id,
                    "session_id": sid,
                    "sequence_id": cmd_seq,
                    "timestamp": ts,
                    "wallet_public_id": wallet_public_id,
                    "operator_public_id": body.operator_public_id,
                    "user_public_id": user_pid,
                    "plan_public_id": plan_public_id,
                    "ai_review_public_id": body.ai_review_public_id,
                    "submitted_notional_usd": caps_guard.submitted_notional_usd,
                }
                await _insert_rest_order_command(repo, cmd_row, caps_guard)
            except Exception as exc:
                await _fail_manual_order_plan(repo, tracker, plan_public_id, ts, exc)
    except CapsViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "error_code": "caps_violation",
                "cap_type": exc.cap_type,
                "attempted": exc.attempted,
                "limit": exc.limit,
            },
        ) from exc
    assert plan_public_id is not None

    plan = await repo.get_execution_plan(plan_public_id, as_of=ts)
    if plan is None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Plan created but not found",
        )

    plan_data = _plan_to_data(plan)
    return ExecutionPlanResponse(
        session_id=sid,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=pid,
        timestamp=ts,
        payload=plan_data,
    )


async def _insert_rest_order_command(
    repo: Repository,
    cmd_row: TradeCommandInsertRow,
    caps_guard: Guard,
) -> tuple[int, str]:
    """Insert one manual REST command and atomically audit any pending cap exemption."""
    exemption = pending_cap_exemption(caps_guard)
    if exemption is None:
        return await insert_wallet_admitted_command(repo, cmd_row)
    result = await insert_wallet_admitted_command(repo, cmd_row, cap_exemption=exemption)
    caps_guard.mark_exemption_audited()
    return result


async def _fail_manual_order_plan(
    repo: Repository, tracker: SequenceTracker, plan_id: str, now: datetime, error: Exception
) -> Never:
    """Record command insertion failure and keep wallet refusals in the caps response."""
    logger.error("Failed to create trade command for plan {}: {}", plan_id, error)
    await repo.update_execution_plan_status(
        public_id=plan_id,
        new_status="failed",
        bus_time=now,
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        last_error=(
            error.cap_type
            if isinstance(error, CapsViolationError)
            else f"TradeCommand creation failed: {error}"
        ),
    )
    if isinstance(error, CapsViolationError):
        raise error
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to create order command",
    ) from error


async def _cancel_plan(
    repo: Repository,
    tracker: SequenceTracker,
    principal: AuthPrincipal,
    plan_public_id: str,
    caps_enforcer: TradingCapsEnforcer,
) -> ExecutionPlanResponse:
    """Shared cancel-plan logic used by the by-id and by-client-order-id routes.

    Delegates to :meth:`PlansCancelService.cancel_by_plan_public_id`
    (REST + MCP share one cancel-plan code path) and maps the
    service's domain exceptions onto the REST HTTP contract:

    * :class:`PlanNotFoundError` → 404
    * :class:`PlanScopeError` → 403 (REST does NOT collapse to 404 like
      MCP does; the existing REST contract surfaces the distinct
      "wallet not accessible" outcome)
    * :class:`PlanAlreadyTerminalError` → 409 with the terminal status
      stamped into the detail
    * :class:`PlanCancelInProgressError` /
      :class:`PlanConcurrentChangeError` /
      :class:`PlanCancelIdempotencyKeyMismatchError` → 409 (the last is
      unreachable for REST today because we pass
      ``idempotency_key=None``, but is mapped defensively so REST
      idempotency callers get the conflict envelope)
    * :class:`CapsViolationError` → 422 (unchanged contract)
    * :class:`PlanCancelEmitError` → 500 ``Failed to emit cancel command``

    Args:
        repo: Repository dependency.
        tracker: REST provenance tracker.
        principal: Authenticated caller.
        plan_public_id: Plan to cancel.
        caps_enforcer: Per-user :class:`TradingCapsEnforcer` used to
            gate the cancel TradeCommand insert against
            caps (cancel rate limit).

    Returns:
        ExecutionPlanResponse wrapping the updated plan.

    Raises:
        HTTPException: 404 if plan not found, 403 if wallet not accessible,
            409 if already terminal or a concurrent status change lost
            the race, 422 on caps rejection, 500 on cancel-command emit
            failure.
    """
    route_context = _build_order_route_context(tracker)
    try:
        updated = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id=plan_public_id,
            idempotency_key=None,
            principal=principal,
            repo=repo,
            tracker=tracker,
            caps_enforcer=caps_enforcer,
            source_surface="rest",
        )
    except PlanNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Execution plan not found",
        ) from exc
    except PlanScopeError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Wallet not accessible",
        ) from exc
    except PlanAlreadyTerminalError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Plan already in terminal status: {exc.status}",
        ) from exc
    except (
        PlanCancelInProgressError,
        PlanConcurrentChangeError,
        PlanCancelIdempotencyKeyMismatchError,
    ) as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Plan status changed concurrently",
        ) from exc
    except CapsViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "error_code": "caps_violation",
                "cap_type": exc.cap_type,
                "attempted": exc.attempted,
                "limit": exc.limit,
            },
        ) from exc
    except PlanPostCancelReloadError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Plan updated but not found",
        ) from exc
    except PlanCancelEmitError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to emit cancel command",
        ) from exc
    return _build_cancel_plan_response(updated, route_context)


@router.post(
    "/{plan_public_id}/cancel",
    openapi_extra=openapi_schema(CancelOrderCommand),
)
async def cancel_order(
    request: Request,
    plan_public_id: str,
    principal: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.CANCEL_ORDERS)),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    command: Annotated[CancelOrderCommand, Depends(json_body(CancelOrderCommand))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    caps_enforcer: Annotated[TradingCapsEnforcer, Depends(get_caps_enforcer_dependency)],
) -> ExecutionPlanResponse:
    """Cancel an active execution plan.

    Verifies the caller has access to the plan's wallet before
    transitioning the plan to cancel_requested status and emitting a
    venue-facing cancel ``TradeCommand`` for the active child order.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        plan_public_id: Plan to cancel (path parameter).
        principal: Authenticated caller holding CANCEL_ORDERS.
        _csrf: CSRF token validation.
        command: Cancel command envelope.
        repo: Repository dependency.
        caps_enforcer: Per-user cap enforcer.

    Returns:
        ExecutionPlanResponse wrapping the updated plan.

    Raises:
        HTTPException: 404 if plan not found, 403 if wallet not accessible
            409 if already terminal.
    """
    del command
    tracker: SequenceTracker = request.app.state.rest_tracker
    return await _cancel_plan(
        repo=repo,
        tracker=tracker,
        principal=principal,
        plan_public_id=plan_public_id,
        caps_enforcer=caps_enforcer,
    )


@router.post(
    "/by-client-order-id/{client_order_id}/cancel",
    openapi_extra=openapi_schema(CancelOrderCommand),
)
async def cancel_order_by_client_order_id(
    request: Request,
    client_order_id: str,
    principal: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.CANCEL_ORDERS)),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    command: Annotated[CancelOrderCommand, Depends(json_body(CancelOrderCommand))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    caps_enforcer: Annotated[TradingCapsEnforcer, Depends(get_caps_enforcer_dependency)],
) -> ExecutionPlanResponse:
    """Cancel an order by its ``client_order_id``.

    Convenience endpoint for the Orders UI that only knows the child
    order's ``client_order_id``. Resolves to the owning execution plan
    via ``trade_commands.plan_public_id`` and then delegates to the
    shared cancel flow.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        client_order_id: Child order client id to cancel.
        principal: Authenticated caller holding CANCEL_ORDERS.
        _csrf: CSRF token validation.
        command: Cancel command envelope.
        repo: Repository dependency.
        caps_enforcer: Per-user cap enforcer.

    Returns:
        ExecutionPlanResponse wrapping the updated plan.

    Raises:
        HTTPException: 404 if no plan linked to this client_order_id
            403 if wallet not accessible, 409 if already terminal.
    """
    del command
    tracker: SequenceTracker = request.app.state.rest_tracker
    plan_public_id = await repo.get_plan_public_id_for_client_order_id(
        client_order_id,
        as_of=datetime.now(UTC),
    )
    if plan_public_id is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="No execution plan found for this client_order_id",
        )
    return await _cancel_plan(
        repo=repo,
        tracker=tracker,
        principal=principal,
        plan_public_id=plan_public_id,
        caps_enforcer=caps_enforcer,
    )
