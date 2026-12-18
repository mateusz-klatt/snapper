"""Authoritative tick-feed routing and safety guards for execution plans.

Shared by REST plan-creation routes and :class:`PlanExecutorService` so paper
and live plans enforce the exact same invariants before arming, on startup
recovery, on registration, and before command dispatch:

- ``mode`` and ``exchange`` must be consistent (``paper`` mode targets the
  ``paper`` exchange; ``live`` mode never targets ``paper``).
- Paper plans bind their exact active ``instrument_public_id`` at ``as_of`` to
  its authoritative ``Instrument.source_exchange`` and active source twin, so
  ``_runtime_symbol_index`` keys on ``<source_exchange>:<native_symbol>`` while
  child order emission stays on ``exchange="paper", mode="paper"``.
- Live plans refuse execution products disabled by
  :func:`~snapper.application.trade.execution_products.product_execution_refusal`
  so an unexecutable live product can never appear armed or protected.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Final
from typing import cast
from typing import get_args

from snapper.application.trade.execution_products import product_execution_refusal
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import MarketDataTypeEnum
from snapper.core.types import MarketSubscribeExchange
from snapper.data.repository import Repository
from snapper.data.repository_types import InstrumentTickRouteRow
from snapper.messaging.schemas.data import TickData
from snapper.messaging.topics.builders import market_topic

VALID_LIVE_TICK_EXCHANGES: Final[frozenset[str]] = frozenset(get_args(MarketSubscribeExchange))
"""Live market-data exchanges permitted to publish live tick topics (excludes ``paper`` and ``polygon``)."""

TICK_ROUTED_PLAN_TYPES: Final[frozenset[str]] = frozenset({"trailing_stop", "bracket"})
"""Plan types that watch live market ticks and require a verified feed route."""


@dataclass(frozen=True, slots=True)
class PlanRouteRefusal:
    """Structured refusal emitted when a plan lacks a safe execution or feed route.

    Attributes:
        error_code: Machine-readable refusal discriminator.
        message: Operator-facing explanation of why the plan was refused or failed.
        details: Structured diagnostic context (never secrets).
    """

    error_code: str
    message: str
    details: JsonObject

    def format_error(self) -> str:
        """Render a single-line visible error string for ``last_error`` storage.

        Returns:
            Error code prefixed onto the operator message.
        """
        return f"{self.error_code}: {self.message}"

    def to_http_detail(self) -> JsonObject:
        """Render the structured HTTP 422 response detail dictionary.

        Returns:
            Dictionary carrying ``error_code``, ``message``, and context fields.
        """
        return {
            "error_code": self.error_code,
            "message": self.message,
            **self.details,
        }


@dataclass(frozen=True, slots=True)
class ResolvedPlanTickRoute:
    """Authoritative verified feed route bound to one execution plan.

    Attributes:
        tick_exchange: Live market-data exchange supplying ticks for evaluation.
        native_instrument: Authoritative canonical native symbol at ``as_of``.
        route_key: Runtime symbol-index key ``"{tick_exchange}:{native_instrument}"``.
        execution_exchange: Venue where child orders are emitted (``paper`` or live).
        mode: Execution mode (``paper`` or ``live``).
        source_exchange: Paper instrument's ``source_exchange``, or ``None`` for live.
    """

    tick_exchange: MarketSubscribeExchange
    native_instrument: str
    route_key: str
    execution_exchange: str
    mode: str
    source_exchange: str | None

    @property
    def expected_tick_topic(self) -> str:
        """Return the authoritative live ZMQ tick topic bound to this route.

        Returns:
            Canonical live topic ``market.<tick_exchange>.<native_instrument>.ticks``.
        """
        return market_topic(
            self.tick_exchange,
            self.native_instrument,
            MarketDataTypeEnum.TICKS,
        )


@dataclass(frozen=True, slots=True)
class PlanTickRouteQuery:
    """Inputs required to verify and resolve a plan's authoritative feed route.

    Attributes:
        instrument_public_id: Plan or cycle instrument UUID.
        exchange: Execution exchange stored on the plan or cycle.
        mode: Execution mode stored on the plan or cycle.
        as_of: Temporal snapshot time for active instrument/symbol lookup.
        native_instrument: Optional native symbol claimed by the caller/params.
        params_source_exchange: Optional ``source_exchange`` stored in plan params.
    """

    instrument_public_id: str
    exchange: str
    mode: str
    as_of: datetime
    native_instrument: str | None = None
    params_source_exchange: str | None = None


def live_tick_route_key(topic: str, tick: TickData) -> str | None:
    """Return ``"{exchange}:{instrument}"`` only for an authoritative live tick frame.

    Enforces replay isolation and live tick-topic venue validation before any
    plan lookup, evaluator invocation, or state mutation:

    - Rejects replay-origin frames (``origin != "live"`` or replay window metadata).
    - Rejects venues outside :data:`VALID_LIVE_TICK_EXCHANGES` (such as ``polygon``).
    - Requires the exact authoritative live tick topic
      ``market.<exchange>.<instrument>.ticks`` (rejecting
      ``market.paper.<source>.<instrument>.ticks`` replay topics and topic/payload
      mismatches).

    Args:
        topic: ZMQ topic the tick frame arrived on.
        tick: Parsed :class:`TickData` payload.

    Returns:
        Route index key ``"{tick.exchange}:{tick.instrument}"`` for an authoritative
        live tick frame, or ``None`` when the frame must be ignored.
    """
    if (
        tick.origin != "live"
        or tick.replay_window_start is not None
        or tick.replay_window_end is not None
    ):
        return None
    if tick.exchange not in VALID_LIVE_TICK_EXCHANGES:
        return None
    expected_topic = market_topic(tick.exchange, tick.instrument, MarketDataTypeEnum.TICKS)
    if topic != expected_topic:
        return None
    return f"{tick.exchange}:{tick.instrument}"


def is_tick_routed_plan_type(plan_type: str) -> bool:
    """Return whether ``plan_type`` relies on tick routing to trigger.

    Args:
        plan_type: Execution plan type string.

    Returns:
        True for tick-driven protective plans (``trailing_stop``, ``bracket``).
    """
    return plan_type in TICK_ROUTED_PLAN_TYPES


def validate_plan_mode_venue(mode: str, exchange: str) -> PlanRouteRefusal | None:
    """Reject inconsistent ``(mode, exchange)`` combinations before arming.

    Args:
        mode: Plan or cycle execution mode.
        exchange: Plan or cycle execution venue.

    Returns:
        A :class:`PlanRouteRefusal` when ``mode`` and ``exchange`` disagree,
        otherwise ``None``.
    """
    if mode == ExecutionModeEnum.PAPER:
        if exchange != ExchangeEnum.PAPER:
            return PlanRouteRefusal(
                error_code="inconsistent_mode_venue",
                message=(f"Paper mode plans must target the 'paper' exchange, not {exchange!r}."),
                details={"mode": mode, "exchange": exchange},
            )
        return None
    if mode == ExecutionModeEnum.LIVE:
        if exchange == ExchangeEnum.PAPER:
            return PlanRouteRefusal(
                error_code="inconsistent_mode_venue",
                message="Live mode plans cannot target the 'paper' exchange.",
                details={"mode": mode, "exchange": exchange},
            )
        return None
    return PlanRouteRefusal(
        error_code="inconsistent_mode_venue",
        message=f"Unsupported execution mode {mode!r} for exchange {exchange!r}.",
        details={"mode": mode, "exchange": exchange},
    )


def validate_plan_live_product(
    mode: str,
    exchange: str,
    native_instrument: str,
) -> PlanRouteRefusal | None:
    """Refuse live plans whose execution product is disabled in Snapper.

    Args:
        mode: Execution mode (only ``live`` is gated here).
        exchange: Target execution exchange.
        native_instrument: Canonical native symbol string.

    Returns:
        A :class:`PlanRouteRefusal` when the live product cannot execute,
        otherwise ``None``.
    """
    if mode != ExecutionModeEnum.LIVE:
        return None
    refusal = product_execution_refusal(native_instrument, exchange)
    if refusal is None:
        return None
    return PlanRouteRefusal(
        error_code=refusal.error_code,
        message=refusal.message,
        details=dict(refusal.details),
    )


def _resolve_paper_tick_exchange(
    query: PlanTickRouteQuery,
    db_route: InstrumentTickRouteRow,
) -> MarketSubscribeExchange | PlanRouteRefusal:
    """Validate and return the live feed exchange for a paper instrument.

    Args:
        query: Route query containing plan/cycle context.
        db_route: Active DB instrument-route row resolved at ``query.as_of``.

    Returns:
        The authoritative :data:`MarketSubscribeExchange` when valid, or a
        :class:`PlanRouteRefusal` on failure.
    """
    source_exchange = db_route["source_exchange"]
    if not source_exchange or source_exchange not in VALID_LIVE_TICK_EXCHANGES:
        return PlanRouteRefusal(
            error_code="paper_source_feed_unavailable",
            message=(
                f"Paper instrument {query.instrument_public_id} has no authoritative "
                f"live tick source_exchange ({source_exchange!r})."
            ),
            details={
                "instrument_public_id": query.instrument_public_id,
                "exchange": query.exchange,
                "source_exchange": source_exchange,
            },
        )
    if db_route["source_instrument_public_id"] is None:
        return PlanRouteRefusal(
            error_code="paper_source_instrument_unavailable",
            message=(
                f"Paper instrument {query.instrument_public_id} references source_exchange "
                f"{source_exchange!r}, but no active source instrument exists at {query.as_of.isoformat()}."
            ),
            details={
                "instrument_public_id": query.instrument_public_id,
                "native_symbol": db_route["native_symbol"],
                "source_exchange": source_exchange,
            },
        )
    if query.params_source_exchange is not None and query.params_source_exchange != source_exchange:
        return PlanRouteRefusal(
            error_code="paper_source_exchange_mismatch",
            message=(
                f"Plan source_exchange {query.params_source_exchange!r} disagrees with "
                f"authoritative instrument source_exchange {source_exchange!r}."
            ),
            details={
                "instrument_public_id": query.instrument_public_id,
                "params_source_exchange": query.params_source_exchange,
                "source_exchange": source_exchange,
            },
        )
    return cast(MarketSubscribeExchange, source_exchange)


def _resolve_live_tick_exchange(
    query: PlanTickRouteQuery,
    native_symbol: str,
) -> MarketSubscribeExchange | PlanRouteRefusal:
    """Validate and return the live feed exchange for a non-paper instrument.

    Args:
        query: Route query containing plan/cycle context.
        native_symbol: Authoritative active symbol from DB.

    Returns:
        The authoritative :data:`MarketSubscribeExchange` when valid, or a
        :class:`PlanRouteRefusal` on failure.
    """
    if query.exchange not in VALID_LIVE_TICK_EXCHANGES:
        return PlanRouteRefusal(
            error_code="tick_feed_exchange_unsupported",
            message=f"Exchange {query.exchange!r} does not produce live tick feeds.",
            details={"exchange": query.exchange, "native_symbol": native_symbol},
        )
    prod_refusal = validate_plan_live_product(query.mode, query.exchange, native_symbol)
    if prod_refusal is not None:
        return prod_refusal
    return cast(MarketSubscribeExchange, query.exchange)


async def resolve_plan_tick_route(
    repo: Repository,
    query: PlanTickRouteQuery,
) -> ResolvedPlanTickRoute | PlanRouteRefusal:
    """Verify mode/venue, instrument identity, feed source, and product support at ``as_of``.

    Args:
        repo: Repository providing atomic active instrument/symbol resolution.
        query: Plan or cycle routing parameters evaluated at ``query.as_of``.

    Returns:
        A :class:`ResolvedPlanTickRoute` when a safe route is proven, or a
        :class:`PlanRouteRefusal` when any precondition fails.
    """
    mode_refusal = validate_plan_mode_venue(query.mode, query.exchange)
    if mode_refusal is not None:
        return mode_refusal
    db_route = await repo.get_instrument_tick_route(query.instrument_public_id, as_of=query.as_of)
    if db_route is None:
        return PlanRouteRefusal(
            error_code="instrument_route_unavailable",
            message=(
                f"No active instrument/symbol row found for {query.instrument_public_id} "
                f"at {query.as_of.isoformat()}."
            ),
            details={
                "instrument_public_id": query.instrument_public_id,
                "exchange": query.exchange,
            },
        )
    if db_route["exchange"] != query.exchange:
        return PlanRouteRefusal(
            error_code="instrument_exchange_mismatch",
            message=(
                f"Instrument {query.instrument_public_id} belongs to exchange "
                f"{db_route['exchange']!r}, not plan exchange {query.exchange!r}."
            ),
            details={
                "instrument_public_id": query.instrument_public_id,
                "instrument_exchange": db_route["exchange"],
                "plan_exchange": query.exchange,
            },
        )
    native_symbol = db_route["native_symbol"]
    if query.native_instrument is not None and query.native_instrument != native_symbol:
        return PlanRouteRefusal(
            error_code="instrument_symbol_mismatch",
            message=(
                f"Plan native_instrument {query.native_instrument!r} disagrees with "
                f"authoritative symbol {native_symbol!r} for {query.instrument_public_id}."
            ),
            details={
                "instrument_public_id": query.instrument_public_id,
                "plan_native_instrument": query.native_instrument,
                "authoritative_native_symbol": native_symbol,
            },
        )
    if query.exchange == ExchangeEnum.PAPER:
        tick_exchange = _resolve_paper_tick_exchange(query, db_route)
    else:
        tick_exchange = _resolve_live_tick_exchange(query, native_symbol)
    if isinstance(tick_exchange, PlanRouteRefusal):
        return tick_exchange
    return ResolvedPlanTickRoute(
        tick_exchange=tick_exchange,
        native_instrument=native_symbol,
        route_key=f"{tick_exchange}:{native_symbol}",
        execution_exchange=query.exchange,
        mode=query.mode,
        source_exchange=db_route["source_exchange"],
    )
