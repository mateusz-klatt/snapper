"""Shared helpers for execution-plan REST routes."""

import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from typing import cast
from uuid import uuid7

from fastapi import HTTPException
from fastapi import Request
from fastapi import status
from loguru import logger

from snapper.api.schemas.orders import ExecutionPlanResponse
from snapper.application.plans.params import core_order_type_from_plan_params
from snapper.application.plans.routing import PlanRouteRefusal
from snapper.application.plans.routing import PlanTickRouteQuery
from snapper.application.plans.routing import ResolvedPlanTickRoute
from snapper.application.plans.routing import resolve_plan_tick_route
from snapper.application.plans.service import PlanExecutorService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.candle_price import candle_mark
from snapper.core.json_types import JsonObject
from snapper.core.numeric import is_positive_finite
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import ExecutionPlanDecisionInsertRow
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import PositionCycleRow
from snapper.data.repository_types import PositionRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionPlanData
from snapper.server.scoping import resolve_readable_wallets
from snapper.server.scoping import resolve_tradable_wallets


@dataclass(frozen=True)
class PlanRouteContext:
    """Common request-scoped timestamps and sequence-tracking state."""

    tracker: SequenceTracker
    stream: str
    now: datetime
    bus_time: datetime
    session_id: str


@dataclass(frozen=True)
class CycleTradingContext:
    """Resolved cycle, verified tick route, and live-position context for plan creation."""

    cycle: PositionCycleRow
    positions: list[PositionRow]
    native_instrument: str
    total_quantity: float
    side: str
    tick_route: ResolvedPlanTickRoute


@dataclass(frozen=True)
class PlanTypeGuard:
    """A route's plan-type restriction and its uniform not-found detail.

    Bundled because they are one decision: what counts as *this* route's
    plan, and what the route says when the requested id is not one. Each
    route module declares a single module-level instance.

    Attributes:
        not_found_detail: HTTP detail raised when the plan is absent or
            fails the type restriction.
        allowed_plan_type: Plan type the loaded plan must match, or
            ``None`` when any plan type is acceptable.
    """

    not_found_detail: str
    allowed_plan_type: str | None = None


@dataclass(frozen=True)
class CancelPlanState:
    """Derived cancellation state for a live execution plan."""

    params: JsonObject
    child_ids: tuple[str, ...]
    has_active_children: bool
    new_status: str
    native_instrument: str | None


def build_plan_route_context(request: Request, stream: str) -> PlanRouteContext:
    """Build shared per-request timing and sequencing context.

    Args:
        request: FastAPI request carrying the REST tracker in app state.
        stream: Logical stream name used for REST sequencing.

    Returns:
        Request-scoped timing and sequencing metadata for one route call.
    """
    tracker = cast(SequenceTracker, request.app.state.rest_tracker)
    now = datetime.now(UTC)
    return PlanRouteContext(
        tracker=tracker,
        stream=stream,
        now=now,
        bus_time=dt.datetime.now(dt.UTC),
        session_id=tracker.session_id,
    )


def find_matching_position(
    positions: list[PositionRow],
    cycle: PositionCycleRow,
) -> PositionRow | None:
    """Return the live position row matching the cycle's stable identity.

    Matching uses ``instrument_public_id`` + ``mode`` +
    ``wallet_public_id`` — never the native symbol spelling (a rename
    would break it) nor the exchange alone; the exchange is checked as
    a defensive assertion and logged when it disagrees.

    Args:
        positions: Open positions visible to the wallet at the route timestamp.
        cycle: Position cycle being used to create or inspect a plan.

    Returns:
        The matching live position row, or ``None`` when no position matches.
    """
    for position in positions:
        if (
            position["instrument_public_id"] == cycle["instrument_public_id"]
            and position["mode"] == cycle["mode"]
            and position["wallet_public_id"] == cycle["wallet_public_id"]
        ):
            if position["exchange"] != cycle["exchange"]:
                logger.warning(
                    f"Plan sizing: position {position['public_id']} matched cycle "
                    f"{cycle['public_id']} by stable identity but exchanges differ "
                    f"({position['exchange']} != {cycle['exchange']})"
                )
            return position
    return None


def resolve_average_price(
    positions: list[PositionRow],
    cycle: PositionCycleRow,
) -> float | None:
    """Return a positive average entry price for the matching position.

    Args:
        positions: Open positions visible to the wallet at the route timestamp.
        cycle: Position cycle being used to create or inspect a plan.

    Returns:
        A positive average entry price, or ``None`` when it cannot be resolved.
    """
    position = find_matching_position(positions, cycle)
    if position is None:
        return None
    average_price = position.get("average_price")
    if average_price is None:
        return None
    average_value = float(average_price)
    if average_value <= 0:
        return None
    return average_value


_CURRENT_PRICE_MAX_AGE_SECONDS: Final[float] = 60.0


def _is_recent_evidence(observed_at: datetime | None, now: datetime) -> bool:
    """Return whether ``observed_at`` is an aware timestamp within the recency window."""
    if observed_at is None or observed_at.utcoffset() is None:
        return False
    age_seconds = (now - observed_at).total_seconds()
    return 0.0 <= age_seconds <= _CURRENT_PRICE_MAX_AGE_SECONDS


def _fresh_position_mark(
    position: PositionRow | None,
    now: datetime,
) -> tuple[float, datetime] | None:
    """Return ``(mark_price, marked_at)`` when the position mark is recent and valid."""
    if position is None or position.get("mark_stale", False):
        return None
    mark = position.get("mark_price")
    marked_at = position.get("marked_at")
    if isinstance(mark, bool) or not isinstance(mark, (int, float)):
        return None
    if not isinstance(marked_at, datetime) or not _is_recent_evidence(marked_at, now):
        return None
    value = float(mark)
    return (value, marked_at) if is_positive_finite(value) else None


def _fresh_candle_close(
    candle: object,
    now: datetime,
) -> tuple[float, datetime] | None:
    """Extract ``(close, evidence_at)`` from a recent active 1m candle projection."""
    if not isinstance(candle, Mapping):
        return None
    close = candle.get("close")
    open_at = candle.get("open_at")
    if isinstance(close, bool) or not isinstance(close, (int, float)):
        return None
    if not isinstance(open_at, datetime):
        return None
    parsed = candle_mark(float(close), open_at, now)
    if parsed is None or not _is_recent_evidence(parsed[1], now):
        return None
    return parsed


async def resolve_current_price(
    *,
    positions: list[PositionRow],
    cycle: PositionCycleRow,
    repo: Repository,
    now: datetime,
) -> float | None:
    """Return a recent current market price for ``cycle``, if available.

    Compares the matched position's recent ``mark_price`` (requiring an aware
    ``marked_at`` within ``_CURRENT_PRICE_MAX_AGE_SECONDS``) against the latest
    active 1m candle close within the same recency window and prefers whichever
    evidence is newer. Database errors from the candle lookup are logged and
    ignored so this convenience guard never prevents arming a stop.

    Args:
        positions: Open positions visible to the wallet at the route timestamp.
        cycle: Open position cycle being protected.
        repo: Repository supplying latest active 1m candle prices.
        now: Route evaluation timestamp (UTC-aware).

    Returns:
        A recent positive finite market price, or ``None`` when unavailable.
    """
    mark_candidate = _fresh_position_mark(find_matching_position(positions, cycle), now)
    candle: object = None
    try:
        candle = await repo.get_active_latest_1m_candle_price(cycle["instrument_public_id"])
    except Exception as exc:
        logger.warning(
            "Current-price 1m candle lookup failed for instrument {}: {}",
            cycle["instrument_public_id"],
            type(exc).__name__,
        )
    candle_candidate = _fresh_candle_close(candle, now)
    if mark_candidate is not None and candle_candidate is not None:
        return (
            mark_candidate[0] if mark_candidate[1] >= candle_candidate[1] else candle_candidate[0]
        )
    if mark_candidate is not None:
        return mark_candidate[0]
    if candle_candidate is not None:
        return candle_candidate[0]
    return None


def resolve_plan_position(
    positions: list[PositionRow],
    cycle: PositionCycleRow,
) -> PositionRow:
    """Return the truthful live position for a plan, or fail closed.

    PnL Phase 2 removed the historical ``cycle.max_qty`` fallback: it
    is the per-cycle PEAK quantity (never reduced), so sizing a plan
    from it after a partial close OVERSTATES the position — the exact
    lie this phase eliminates. Missing position truth, a direction
    disagreeing with the cycle, or a position whose open-cycle link is
    NULL or points at a DIFFERENT cycle (the multi-strategy paper
    ambiguity, reachable by direct REST callers), or an exchange that
    disagrees with the cycle (an instrument re-homed by
    revise_instrument keeps its public id — a reduce-only command must
    never target the wrong venue) all reject with 422 instead of
    guessing.

    Args:
        positions: Open positions visible to the wallet at the route timestamp.
        cycle: Position cycle being used to create or inspect a plan.

    Returns:
        The verified live position row backing the plan.

    Raises:
        HTTPException: 422 when position truth is missing or
            inconsistent with the cycle.
    """
    position = find_matching_position(positions, cycle)
    if position is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                "No truthful live position found for this cycle — refusing "
                "to size the plan from historical cycle peaks"
            ),
        )
    if position["exchange"] != cycle["exchange"]:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                "Position exchange disagrees with the cycle (instrument was "
                "re-homed to another venue) — refusing to size the plan"
            ),
        )
    expected_sign = 1.0 if cycle["direction"] == "long" else -1.0
    if position["quantity"] * expected_sign <= 0:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=("Live position direction disagrees with the cycle — refusing to size the plan"),
        )
    cycle_pid = position["position_cycle_public_id"]
    if cycle_pid is None or cycle_pid != cycle["public_id"]:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                "Position is not unambiguously linked to this cycle "
                "(multi-cycle ambiguity) — refusing to size the plan"
            ),
        )
    return position


async def load_open_accessible_cycle(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    route_context: PlanRouteContext,
    position_cycle_public_id: str,
) -> PositionCycleRow:
    """Load an open position cycle the caller may TRADE on.

    Only plan-creation routes call this, so it resolves through the trade
    plane: a personal read grant must never let a caller arm a plan.

    Args:
        repo: Repository used for cycle lookup.
        principal: Authenticated caller making the REST request.
        route_context: Request-scoped timing and sequencing metadata.
        position_cycle_public_id: Public id of the target position cycle.

    Returns:
        Open position-cycle row visible to the caller.
    """
    cycle = await repo.get_position_cycle_by_public_id(
        position_cycle_public_id,
        as_of=route_context.now,
    )
    if cycle is None or cycle["status"] != "open":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Position cycle not found or not open",
        )
    await resolve_tradable_wallets(
        principal=principal,
        repo=repo,
        wallet_public_id=cycle["wallet_public_id"],
        operator_public_id=cycle["operator_public_id"],
    )
    return cycle


async def load_cycle_trading_context(
    *,
    service: PlanExecutorService,
    repo: Repository,
    route_context: PlanRouteContext,
    cycle: PositionCycleRow,
    capability_name: str,
) -> CycleTradingContext:
    """Load an open, wallet-accessible cycle, verified tick route, and live position state.

    Verifies mode/venue consistency, authoritative tick routing (binding paper
    instruments to their active ``source_exchange`` and source twin), live
    execution product support, required venue capabilities, and live position
    sizing truth before allowing any protective plan to arm.

    Args:
        service: Plan executor used to validate venue capabilities.
        repo: Repository used for instrument-route, cycle, and position lookups.
        route_context: Request-scoped timing and sequencing metadata.
        cycle: Open, wallet-accessible cycle resolved by the route.
        capability_name: Capability bundle required for the plan type.

    Returns:
        Resolved cycle, verified tick route, position, and side context.
    """
    route_outcome = await resolve_plan_tick_route(
        repo,
        PlanTickRouteQuery(
            instrument_public_id=cycle["instrument_public_id"],
            exchange=cycle["exchange"],
            mode=cycle["mode"],
            as_of=route_context.now,
        ),
    )
    if isinstance(route_outcome, PlanRouteRefusal):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=route_outcome.to_http_detail(),
        )
    missing = await service._check_capabilities(
        capability_name,
        cycle["exchange"],
        cycle["instrument_public_id"],
    )
    if missing:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Venue missing required capabilities: {', '.join(missing)}",
        )
    positions = await repo.get_positions(
        as_of=route_context.now,
        wallet_public_ids=[cycle["wallet_public_id"]],
    )
    position = resolve_plan_position(positions, cycle)
    if position["instrument"] != route_outcome.native_instrument:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail={
                "error_code": "instrument_symbol_mismatch",
                "message": (
                    f"Position instrument {position['instrument']!r} disagrees with "
                    f"authoritative symbol {route_outcome.native_instrument!r}."
                ),
                "position_instrument": position["instrument"],
                "authoritative_native_symbol": route_outcome.native_instrument,
            },
        )
    total_quantity = abs(position["quantity"])
    return CycleTradingContext(
        cycle=cycle,
        positions=positions,
        native_instrument=position["instrument"],
        total_quantity=total_quantity,
        side="buy" if cycle["direction"] == "long" else "sell",
        tick_route=route_outcome,
    )


def plan_to_data(plan: ExecutionPlanRow) -> ExecutionPlanData:
    """Project a repository plan row into the response schema.

    Args:
        plan: Repository execution-plan row to serialize for the API response.

    Returns:
        Schema payload containing the plan fields exposed over REST.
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


def build_execution_plan_response(
    plan: ExecutionPlanRow,
    route_context: PlanRouteContext,
) -> ExecutionPlanResponse:
    """Build a standard REST response wrapping an execution plan.

    Args:
        plan: Repository execution-plan row to expose.
        route_context: Request-scoped timing and sequencing metadata.

    Returns:
        REST response envelope containing the serialized plan payload.
    """
    return ExecutionPlanResponse(
        session_id=route_context.session_id,
        sequence_id=route_context.tracker.next_sequence(route_context.stream),
        public_id=str(uuid7()),
        timestamp=route_context.bus_time,
        payload=plan_to_data(plan),
    )


async def live_stop_cap_warning(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    cycle: PositionCycleRow,
    total_quantity: float,
) -> str | None:
    """Return a creation warning when the creator's live caps would refuse a stop close.

    Does not block stop creation so the owner keeps a protective plan armed if
    limits are raised later or the reduction exemption applies.

    Args:
        repo: Repository supplying per-user trading caps.
        principal: Authenticated creator whose limits apply when the stop fires.
        cycle: Open position cycle the stop protects.
        total_quantity: Total base quantity the stop will attempt to close.

    Returns:
        Human-readable warning text, or ``None`` for paper stops or compatible caps.
    """
    if cycle["mode"] != ExecutionModeEnum.LIVE:
        return None
    user_public_id = principal.user_public_id or principal.username
    caps = await repo.get_user_trading_caps(user_public_id)
    if caps is None:
        return (
            "No live trading caps are configured for this user (live_caps_row_required); "
            "this stop will stay waiting when triggered until caps are set."
        )
    raw_limit = caps.get("max_order_quantity_per_instrument")
    limit_value: object = (
        raw_limit.get(cycle["instrument_public_id"])
        if isinstance(raw_limit, Mapping)
        else raw_limit
    )
    if limit_value is None or isinstance(limit_value, bool):
        return None
    try:
        limit = Decimal(str(limit_value))
    except (InvalidOperation, ValueError):
        return None
    if Decimal(str(total_quantity)) > limit:
        return (
            f"Stop quantity {total_quantity} exceeds your "
            f"max_order_quantity_per_instrument ({limit}); this stop will stay waiting "
            "when triggered unless your limit is raised or the reduction exemption applies."
        )
    return None


async def insert_execution_plan_or_raise(
    *,
    repo: Repository,
    row: ExecutionPlanInsertRow,
    duplicate_detail: str,
    failure_detail: str,
    failure_log: str,
) -> str:
    """Insert a plan row and map duplicate or generic failures to HTTP errors.

    Args:
        repo: Repository used to persist the execution plan.
        row: Insert row to write.
        duplicate_detail: HTTP detail to use for duplicate-key conflicts.
        failure_detail: HTTP detail to use for generic write failures.
        failure_log: Log message prefix for generic write failures.

    Returns:
        Public id of the inserted execution plan.
    """
    try:
        _plan_id, plan_public_id = await repo.insert_execution_plan(row)
        return plan_public_id
    except Exception as exc:
        err_str = str(exc).lower()
        if "unique" in err_str or "duplicate" in err_str:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=duplicate_detail,
            ) from exc
        logger.error("{}: {}", failure_log, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=failure_detail,
        ) from exc


async def get_execution_plan_or_500(
    *,
    repo: Repository,
    plan_public_id: str,
    as_of: datetime,
    detail: str,
) -> ExecutionPlanRow:
    """Load a plan after a successful write, failing hard if missing.

    Args:
        repo: Repository used to load the execution plan.
        plan_public_id: Public id of the plan to reload.
        as_of: Temporal snapshot used for the lookup.
        detail: HTTP detail to raise when the plan cannot be reloaded.

    Returns:
        The reloaded execution-plan row.
    """
    plan = await repo.get_execution_plan(plan_public_id, as_of=as_of)
    if plan is None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=detail,
        )
    return plan


async def insert_execution_plan_decision(
    *,
    repo: Repository,
    route_context: PlanRouteContext,
    row: ExecutionPlanDecisionInsertRow,
) -> None:
    """Insert an execution-plan decision stamped with REST provenance.

    Args:
        repo: Repository used to persist the decision row.
        route_context: Request-scoped timing and sequencing metadata.
        row: Decision row to insert.
    """
    await repo.insert_execution_plan_decision(
        row=row,
        bus_time=route_context.bus_time,
        session_id=route_context.session_id,
        sequence_id=route_context.tracker.next_sequence(route_context.stream),
    )


async def insert_execution_plan_decision_best_effort(
    *,
    repo: Repository,
    route_context: PlanRouteContext,
    row: ExecutionPlanDecisionInsertRow,
    failure_log: str,
) -> None:
    """Insert a decision row, logging failures without failing the request.

    Args:
        repo: Repository used to persist the decision row.
        route_context: Request-scoped timing and sequencing metadata.
        row: Decision row to insert.
        failure_log: Log message prefix used when the insert fails.
    """
    try:
        await insert_execution_plan_decision(
            repo=repo,
            route_context=route_context,
            row=row,
        )
    except Exception as exc:
        logger.error("{} {}: {}", failure_log, row["plan_public_id"], exc)


async def _load_execution_plan_or_404(
    *,
    repo: Repository,
    plan_public_id: str,
    as_of: datetime,
    guard: PlanTypeGuard,
) -> ExecutionPlanRow:
    """Load a plan by id and validate its type, 404 when absent or mismatched.

    Shared lookup for the readable and tradable loaders. It deliberately
    performs NO authorization: the two loaders differ only in which scoping
    primitive they then apply, and that difference must stay visible at
    their call sites rather than hidden behind a flag.
    """
    plan = await repo.get_execution_plan(plan_public_id, as_of=as_of)
    if plan is None or (
        guard.allowed_plan_type is not None and plan["plan_type"] != guard.allowed_plan_type
    ):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=guard.not_found_detail,
        )
    return plan


async def load_readable_execution_plan(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    plan_public_id: str,
    as_of: datetime,
    guard: PlanTypeGuard,
) -> ExecutionPlanRow:
    """Load a plan the caller may SEE (GET detail surfaces).

    Resolves through the read plane, so a user with no operator membership
    but an active ``wallet_user_read_grants`` row on the plan's wallet can
    open the plan. The plan's ``operator_public_id`` is deliberately NOT
    passed as a narrowing parameter: the wallet is the authoritative read
    boundary, and narrowing on the record's owning operator would 403
    exactly the read-granted principal this plane exists to serve.

    Args:
        repo: Repository used to load the execution plan.
        principal: Authenticated caller making the REST request.
        plan_public_id: Public id of the plan to load.
        as_of: Temporal snapshot used for the lookup.
        guard: Route's plan-type restriction and not-found detail.

    Returns:
        Readable execution-plan row matching the request.
    """
    plan = await _load_execution_plan_or_404(
        repo=repo,
        plan_public_id=plan_public_id,
        as_of=as_of,
        guard=guard,
    )
    await resolve_readable_wallets(
        principal=principal,
        repo=repo,
        wallet_public_id=plan["wallet_public_id"],
    )
    return plan


async def load_tradable_execution_plan(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    plan_public_id: str,
    as_of: datetime,
    guard: PlanTypeGuard,
) -> ExecutionPlanRow:
    """Load a plan the caller may ACT on (POST cancel / plan-action surfaces).

    Resolves through the trade plane exactly as before the read/trade
    split, including the plan's ``operator_public_id`` narrowing, so a
    personal read grant can never authorize a cancel.

    Args:
        repo: Repository used to load the execution plan.
        principal: Authenticated caller making the REST request.
        plan_public_id: Public id of the plan to load.
        as_of: Temporal snapshot used for the lookup.
        guard: Route's plan-type restriction and not-found detail.

    Returns:
        Tradable execution-plan row matching the request.
    """
    plan = await _load_execution_plan_or_404(
        repo=repo,
        plan_public_id=plan_public_id,
        as_of=as_of,
        guard=guard,
    )
    await resolve_tradable_wallets(
        principal=principal,
        repo=repo,
        wallet_public_id=plan["wallet_public_id"],
        operator_public_id=plan.get("operator_public_id"),
    )
    return plan


def ensure_plan_not_terminal(
    *,
    plan: ExecutionPlanRow,
    terminal_statuses: frozenset[str],
) -> None:
    """Reject cancellation of already-terminal plans.

    Args:
        plan: Execution plan being cancelled.
        terminal_statuses: Status set treated as terminal for the route.
    """
    if plan["status"] in terminal_statuses:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Plan already in terminal status: {plan['status']}",
        )


def build_cancel_plan_state(
    *,
    service: PlanExecutorService,
    plan: ExecutionPlanRow,
) -> CancelPlanState:
    """Derive child-order and status-transition state for cancellation.

    Args:
        service: Plan executor used to inspect tracked child orders.
        plan: Execution plan being cancelled.

    Returns:
        Derived cancellation state used by the cancel flow.
    """
    params = plan["params"]
    child_ids = tuple(service._extract_child_ids(cast(dict[str, object], params)))
    has_active_children = len(child_ids) > 0
    native_instrument_value = params.get("native_instrument")
    native_instrument = (
        native_instrument_value if isinstance(native_instrument_value, str) else None
    )
    return CancelPlanState(
        params=params,
        child_ids=child_ids,
        has_active_children=has_active_children,
        new_status=(
            ExecutionPlanStatusEnum.CANCEL_REQUESTED
            if has_active_children
            else ExecutionPlanStatusEnum.CANCELLED
        ),
        native_instrument=native_instrument,
    )


async def request_plan_status_transition(
    *,
    repo: Repository,
    route_context: PlanRouteContext,
    plan_public_id: str,
    new_status: str,
    completed_at: datetime | None,
) -> None:
    """Transition a plan status, rejecting concurrent updates.

    Args:
        repo: Repository used to update the execution plan.
        route_context: Request-scoped timing and sequencing metadata.
        plan_public_id: Public id of the plan being updated.
        new_status: Status requested by the route.
        completed_at: Completion timestamp for terminal transitions, if any.
    """
    new_id = await repo.update_execution_plan_status(
        public_id=plan_public_id,
        new_status=new_status,
        bus_time=route_context.bus_time,
        session_id=route_context.session_id,
        sequence_id=route_context.tracker.next_sequence(route_context.stream),
        cancel_requested_at=route_context.now,
        completed_at=completed_at,
    )
    if new_id is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Plan status changed concurrently",
        )


def build_cancel_submission(
    *,
    principal: AuthPrincipal,
    plan: ExecutionPlanRow,
    params: JsonObject,
) -> TradeCommandSubmission:
    """Build the cap-enforcer submission for a cancel action.

    Args:
        principal: Authenticated caller requesting cancellation.
        plan: Execution plan being cancelled.
        params: Persisted plan params used to infer venue order metadata.

    Returns:
        Caps-enforcer submission representing the cancel action.
    """
    return TradeCommandSubmission(
        user_public_id=principal.user_public_id,
        operator_public_id=plan.get("operator_public_id"),
        wallet_public_id=plan["wallet_public_id"],
        instrument_public_id=plan.get("instrument_public_id"),
        command_type="cancel",
        side=plan["side"],
        order_type=core_order_type_from_plan_params(params),
        quantity=None,
        price=None,
        source_surface="rest",
        idempotency_key=None,
    )


async def _lookup_exchange_order_id(
    *,
    repo: Repository,
    route_context: PlanRouteContext,
    plan_public_id: str,
    child_client_order_id: str,
) -> str | None:
    """Resolve the exchange order id for a child order, logging failures."""
    try:
        return await repo.get_exchange_order_id_for_client_order_id(
            child_client_order_id,
            as_of=route_context.now,
        )
    except Exception as exc:
        logger.error("Cancel venue lookup failed for {}: {}", plan_public_id, exc)
        return None


def _build_cancel_trade_command(
    *,
    principal: AuthPrincipal,
    plan: ExecutionPlanRow,
    route_context: PlanRouteContext,
    params: JsonObject,
    child_client_order_id: str,
    native_instrument: str,
    exchange_order_id: str | None,
) -> TradeCommandInsertRow:
    """Build a venue-facing cancel TradeCommand for one child order."""
    return TradeCommandInsertRow(
        command_type="cancel",
        shard_key=plan["shard_key"],
        exchange=plan["exchange"],
        instrument=native_instrument,
        mode=plan["mode"],
        strategy_id=plan["plan_type"],
        client_order_id=child_client_order_id,
        venue_client_id=child_client_order_id,
        side=plan["side"],
        order_type=core_order_type_from_plan_params(params),
        quantity=plan["total_quantity"],
        price=cast(float | None, params.get("price")),
        leverage=cast(int | None, params.get("leverage")),
        reduce_only=False,
        status=TradeCommandStatusEnum.CREATED,
        created_at=route_context.now,
        correlation_id=plan["public_id"],
        session_id=route_context.session_id,
        sequence_id=route_context.tracker.next_sequence(route_context.stream),
        timestamp=route_context.bus_time,
        wallet_public_id=plan["wallet_public_id"],
        operator_public_id=plan.get("operator_public_id"),
        user_public_id=principal.user_public_id or principal.username,
        plan_public_id=plan["public_id"],
        exchange_order_id=exchange_order_id,
    )


async def prepare_cancel_trade_commands(
    *,
    repo: Repository,
    route_context: PlanRouteContext,
    principal: AuthPrincipal,
    plan: ExecutionPlanRow,
    cancel_state: CancelPlanState,
) -> list[tuple[str, TradeCommandInsertRow]]:
    """Build cancel TradeCommands for every active child order.

    Args:
        repo: Repository used for venue-order-id lookups.
        route_context: Request-scoped timing and sequencing metadata.
        principal: Authenticated caller requesting cancellation.
        plan: Execution plan being cancelled.
        cancel_state: Derived cancellation state for the plan.

    Returns:
        Prepared ``(child_client_order_id, cancel_command)`` tuples ready to insert.
    """
    if cancel_state.native_instrument is None:
        return []
    commands: list[tuple[str, TradeCommandInsertRow]] = []
    for child_client_order_id in cancel_state.child_ids:
        exchange_order_id = await _lookup_exchange_order_id(
            repo=repo,
            route_context=route_context,
            plan_public_id=plan["public_id"],
            child_client_order_id=child_client_order_id,
        )
        cancel_command = _build_cancel_trade_command(
            principal=principal,
            plan=plan,
            route_context=route_context,
            params=cancel_state.params,
            child_client_order_id=child_client_order_id,
            native_instrument=cancel_state.native_instrument,
            exchange_order_id=exchange_order_id,
        )
        commands.append((child_client_order_id, cancel_command))
    return commands


def caps_violation_detail(exc: CapsViolationError) -> JsonObject:
    """Project a caps violation into the public HTTP detail shape.

    Args:
        exc: Raised caps violation from the enforcer guard.

    Returns:
        HTTP detail payload exposed by REST routes.
    """
    return {
        "error_code": "caps_violation",
        "cap_type": exc.cap_type,
        "attempted": exc.attempted,
        "limit": exc.limit,
    }


async def handle_cancel_command_insert_failure(
    *,
    repo: Repository,
    route_context: PlanRouteContext,
    plan: ExecutionPlanRow,
    child_client_order_id: str,
    exc: Exception,
) -> None:
    """Compensate a failed cancel-command insert and raise HTTP 500.

    Args:
        repo: Repository used to compensate the plan status.
        route_context: Request-scoped timing and sequencing metadata.
        plan: Execution plan whose child cancel insert failed.
        child_client_order_id: Client order id of the child being cancelled.
        exc: Original insert exception.
    """
    logger.error(
        "Failed to insert cancel command for plan {} child {}: {}",
        plan["public_id"],
        child_client_order_id,
        exc,
    )
    try:
        await repo.update_execution_plan_status(
            public_id=plan["public_id"],
            new_status=ExecutionPlanStatusEnum.FAILED,
            bus_time=route_context.bus_time,
            session_id=route_context.session_id,
            sequence_id=route_context.tracker.next_sequence(route_context.stream),
            last_error=f"Cancel command insert failed: {exc}",
            completed_at=route_context.now,
        )
    except Exception as compensation_exc:
        logger.error(
            "Compensation to failed also failed for plan {}: {}",
            plan["public_id"],
            compensation_exc,
        )
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to emit cancel command",
    ) from exc
