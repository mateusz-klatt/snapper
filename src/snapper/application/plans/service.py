"""PlanExecutorService — registered process that evaluates execution plans.

Subscribes to tick and execution ZMQ topics and dispatches events to
the correct PlanEvaluator instance for each active plan. Handles plan
lifecycle (create → active → completed/cancelled/failed), periodic
checkpointing, and crash recovery from persisted checkpoints.
Dispatches to the registered evaluator set (manual_once, bracket,
trailing_stop).
"""

import asyncio
import contextlib
import copy
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Any
from typing import Literal
from typing import cast
from uuid import uuid7

import zmq
import zmq.asyncio
from loguru import logger
from sqlalchemy.exc import DisconnectionError
from sqlalchemy.exc import InterfaceError
from sqlalchemy.exc import OperationalError

from snapper.application.notify.rules.dedup import STOP_WAITING_DEDUP_KEY_META_KEY
from snapper.application.notify.rules.rejection_audience import waiting_stop_dedup_key
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StopState
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.plans.bracket import BracketEvaluator
from snapper.application.plans.evaluator import PlanEvaluator
from snapper.application.plans.manual_once import ManualOnceEvaluator
from snapper.application.plans.params import core_order_type_from_plan_params
from snapper.application.plans.routing import VALID_LIVE_TICK_EXCHANGES
from snapper.application.plans.routing import PlanRouteRefusal
from snapper.application.plans.routing import PlanTickRouteQuery
from snapper.application.plans.routing import ResolvedPlanTickRoute
from snapper.application.plans.routing import is_tick_routed_plan_type
from snapper.application.plans.routing import live_tick_route_key
from snapper.application.plans.routing import resolve_plan_tick_route
from snapper.application.plans.routing import validate_plan_mode_venue
from snapper.application.plans.settlement import PlanSettlementCandidate
from snapper.application.plans.settlement import PlanSettlementSkipped
from snapper.application.plans.settlement import extract_plan_child_ids
from snapper.application.plans.settlement import inspect_plan_settlement
from snapper.application.plans.settlement import settle_single_recovered_plan
from snapper.application.plans.settlement import verify_plan_child_settlement_candidate
from snapper.application.plans.trailing_stop import TrailingStopEvaluator
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.registry import register_process
from snapper.application.trade.cancel_target import CancelHydrationStamp
from snapper.application.trade.cancel_target import CancelTargetIdentityReader
from snapper.application.trade.cancel_target import cancel_target_exchange_order_id
from snapper.application.trade.cancel_target import resolve_and_hydrate_awaiting_target_cancel
from snapper.application.trade.cancel_target import target_end_time
from snapper.application.trade.caps_enforcer import USER_LIMIT_REFUSAL_CODES
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.caps_enforcer import pending_cap_exemption
from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.application.trade.live_cap_exemption import PendingCapExemption
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.margin_residual_close import (
    persist_margin_residual_refusal_if_applicable,
)
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.config.settings import AppSettings
from snapper.config.settings import get_settings
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.types import TERMINAL_EXECUTION_PLAN_STATUSES
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.database_outage import cause_chain
from snapper.data.database_outage import reports_outage
from snapper.data.live_halt_store import OAUTH_LIVE_HALT_FENCE_PARAM
from snapper.data.order_resolution_admission import EXIT_RETRYABLE_CODES
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.protective_plan_recovery import PROTECTIVE_PLAN_TYPES
from snapper.data.protective_plan_recovery import load_protective_retry_source
from snapper.data.protective_plan_recovery import plan_command_key
from snapper.data.protective_plan_recovery import recover_protective_children
from snapper.data.protective_plan_recovery import release_refused_protective_reservation
from snapper.data.protective_plan_recovery import replace_refused_protective_child
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository_types import ExecutionPlanCheckpointRow
from snapper.data.repository_types import ExecutionPlanDecisionInsertRow
from snapper.data.repository_types import ExecutionPlanDecisionOutboxInsertRow
from snapper.data.repository_types import ExecutionPlanDecisionOutboxRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import HWM_ORDER_FLOW
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import ExecutionPlanDecisionEventData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import TickData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message
from snapper.messaging.topics.builders import heartbeat_topic
from snapper.messaging.topics.builders import plans_decisions_topic

_EVALUATOR_REGISTRY: dict[str, type[PlanEvaluator]] = {
    "manual_once": ManualOnceEvaluator,
    "bracket": BracketEvaluator,
    "trailing_stop": TrailingStopEvaluator,
}

_CHECKPOINT_INTERVAL_S = 10.0
_SLOW_JOINER_STABILIZATION_S = 0.5
_DECISION_OUTBOX_RETRY_INTERVAL_S = 30.0
_DECISION_OUTBOX_BATCH_SIZE = 100
_DECISION_OUTBOX_GIVE_UP_AFTER_ATTEMPTS = 3
_DECISION_OUTBOX_BACKOFF_BASE_S = 30.0
_DECISION_OUTBOX_BACKOFF_CAP_S = 300.0
_DECISION_OUTBOX_STREAM = "plan_decisions_outbox"
_TERMINAL_STATUSES: frozenset[str] = TERMINAL_EXECUTION_PLAN_STATUSES
_HALT_RETRY_BASE_DELAY_S = 2.0
_HALT_RETRY_MAX_DELAY_S = 30.0
_TRANSIENT_DISPATCH_ERRORS: tuple[type[Exception], ...] = (
    OperationalError,
    InterfaceError,
    DisconnectionError,
    TimeoutError,
)
_HALT_BLOCKED_ALERT_AFTER = timedelta(seconds=60)
_HALT_BLOCKED_ALERT_INTERVAL = timedelta(seconds=900)
_EVALUATOR_ERROR_ALERT_THRESHOLD = 3
_EVALUATOR_ERROR_ALERT_INTERVAL = timedelta(seconds=900)
_HALT_HEARTBEAT_TOPIC = heartbeat_topic("strategy", "plan_executor")
_HALT_HEARTBEAT_COMPONENT = "strategy.plan_executor"
_HALT_WARNING_BURST_FRAMES = 3
_LIVE_STOP_LIMIT_CODES: frozenset[str] = USER_LIMIT_REFUSAL_CODES | {
    LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
    LIVE_WALLET_EXPOSURE_CAP_EXCEEDED,
}
"""Limits that keep a live stop armed, besides :data:`EXIT_RETRYABLE_CODES`.

The close can pass later: a person changes a limit, a price returns, or a new
account reading covers it. The EUR cap per order also refuses while no current price
is known. The wallet cap refuses only a close that the wallet's position doesn't
cover. Other refusals mean that the close no longer fits the position. Then the plan
ends, and the wallet's owners are told.
"""
_STOP_NOTICE_CODES: frozenset[str] = _LIVE_STOP_LIMIT_CODES | {LIVE_CAP_REDUCTION_UNPROVEN}
"""Refusals of a live stop that the wallet's owners hear about at once.

A limit refuses the close, and nothing proves that it may pass.
"""
_STOP_NOTICE_INTERVAL = timedelta(minutes=16)
"""Time between two notices that the same refusal goes on.

It is a little longer than the spacing of the alerts, so that no repeated notice is
dropped there.
"""


@dataclass(slots=True)
class _HaltRetryState:
    """Cooldown and alert state for a protective plan whose close is blocked or unsent.

    Attributes:
        first_blocked_at: When the first close was committed, or first refused.
        next_attempt_at: Earliest time of the next attempt.
        attempts: Refusals in a row, which set the backoff.
        last_code: Latest refusal code, or the error that ended the unsent close.
        alerted_at: When operators were last alerted.
    """

    first_blocked_at: datetime
    next_attempt_at: datetime
    attempts: int
    last_code: str
    alerted_at: datetime | None = None
    child_may_exist: bool = False


def _halt_retry_delay_seconds(attempts: int) -> float:
    """Return capped exponential backoff after a retryable live halt refusal."""
    scaled: float = _HALT_RETRY_BASE_DELAY_S * (2 ** max(attempts - 1, 0))
    return min(scaled, _HALT_RETRY_MAX_DELAY_S)


def _decision_outbox_backoff_seconds(attempt_number: int) -> float:
    """Return capped exponential backoff for a failed decision publish attempt."""
    exp = max(attempt_number - 1, 0)
    scaled: float = _DECISION_OUTBOX_BACKOFF_BASE_S * (2**exp)
    return min(scaled, _DECISION_OUTBOX_BACKOFF_CAP_S)


def _is_transient_dispatch_error(exc: BaseException) -> bool:
    """Return whether exc represents a database outage rather than a bare OSError."""
    for cause in cause_chain(exc):
        if isinstance(cause, _TRANSIENT_DISPATCH_ERRORS):
            return True
        if type(cause) is OSError:
            continue
        if reports_outage(cause):
            return True
    return False


@register_process(
    "plan_executor",
    description="ExecutionPlan evaluator runtime",
    priority=45,
    role=ProcessRoleEnum.CORE,
    tags=("execution", "plans", "orders"),
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class PlanExecutorService(RegisterableProcess):
    """Evaluates active execution plans and emits TradeCommands.

    Subscribes to ``market.*.ticks`` and ``orders.events.*`` on the
    broker, recovers active plans from DB on startup, dispatches events
    to per-plan evaluators, propagates fills into plan state, and
    periodically checkpoints evaluator state.

    Attributes:
        settings: Application settings.
        repository: Database repository for plan persistence.
        tracker: Sequence tracker for provenance stamping.
        plans: In-memory registry of active plans keyed by public_id.
        evaluators: Evaluator instances keyed by plan public_id.
    """

    def __init__(
        self,
        *,
        caps_enforcer: TradingCapsEnforcer | None = None,
    ) -> None:
        """Initialize the plan executor service.

        Args:
            caps_enforcer: Optional :class:`TradingCapsEnforcer` for
                pre-insert cap enforcement on emitted commands.
                ``None`` defers construction to :meth:`start`, which
                lazy-builds the enforcer for
                :class:`SQLAlchemyRepository` repositories; with
                non-SQLAlchemy repositories (test fixtures) commands
                insert without cap enforcement.
        """
        self.settings: AppSettings = get_settings()
        self.repository = get_repository(self.settings.db_url)
        self.tracker = SequenceTracker()
        self.plans: dict[str, ExecutionPlanRow] = {}
        self.evaluators: dict[str, PlanEvaluator] = {}
        self._watermarks: dict[str, int] = {}
        self._last_tick_timestamps: dict[str, datetime | None] = {}
        self._last_checkpoint_signatures: dict[str, tuple[JsonObject, int]] = {}
        self._client_order_id_index: dict[str, str] = {}
        self._runtime_symbol_index: dict[str, set[str]] = {}
        self._registered_symbol_keys: dict[str, str] = {}
        self._registered_route_bindings: dict[str, ResolvedPlanTickRoute] = {}
        self._plan_locks: dict[str, asyncio.Lock] = {}
        self._running = False
        self._zmq_context: zmq.asyncio.Context | None = None
        self._subscriber: ValidatedSubscriber | None = None
        self._publisher: ValidatedPublisher | None = None
        self._caps_enforcer = caps_enforcer
        self._decision_outbox_task: asyncio.Task[None] | None = None
        self._halt_retry_state: dict[str, _HaltRetryState] = {}
        self._stop_notices: dict[str, dict[str, datetime]] = {}
        self._evaluator_error_counts: dict[tuple[str, str], int] = {}
        self._evaluator_error_alerted_at: dict[tuple[str, str], datetime] = {}
        self._halt_heartbeat_sequence = 0
        self._halt_alert_active = False

    async def start(self) -> None:
        """Start the plan executor: set up subscriber, recover plans, run loops.

        The subscriber is wired up **before** recovery so that any
        venue events triggered by the recovery path (e.g., re-emitted
        stranded cancels from ``_reemit_stranded_cancel``) cannot be
        lost on the "subscriber not connected yet" race window. A
        brief slow-joiner stabilization sleep gives the XPUB/XSUB
        broker time to propagate the subscription before recovery
        starts emitting commands.

        A start that fails or is cancelled before the loops run, for example
        because recovery cannot read the database, stops the service first.
        The process launcher does not do it, and each retry would otherwise
        leak a ZMQ context.
        """
        logger.info("PlanExecutorService starting")
        if self._caps_enforcer is None and isinstance(self.repository, SQLAlchemyRepository):
            pricing = USDConverter(repository=self.repository)
            self._caps_enforcer = TradingCapsEnforcer(repository=self.repository, pricing=pricing)
        try:
            await self._connect_and_recover()
        except BaseException:
            await self.stop()
            raise
        self._running = True
        logger.info(
            "PlanExecutorService started with {} active plans",
            len(self.plans),
        )
        try:
            await self._run_loop()
        finally:
            await self._stop_decision_outbox_drainer()

    async def _connect_and_recover(self) -> None:
        """Open the sockets and the decision outbox, then recover active plans."""
        self._setup_subscriber()
        self._setup_publisher()
        await self._drain_decision_outbox_once()
        self._start_decision_outbox_drainer()
        if self._subscriber is not None:
            await asyncio.sleep(_SLOW_JOINER_STABILIZATION_S)
        await self._recover_plans()

    async def stop(self) -> None:
        """Gracefully stop the plan executor."""
        self._running = False
        await self._stop_decision_outbox_drainer()
        if self._subscriber is not None:
            with contextlib.suppress(Exception):
                self._subscriber.close()
            self._subscriber = None
        if self._zmq_context is not None:
            with contextlib.suppress(Exception):
                self._zmq_context.destroy(linger=0)
            self._zmq_context = None
        self._publisher = None
        logger.info("PlanExecutorService stopped")

    def _setup_subscriber(self) -> None:
        """Create ZMQ subscriber and subscribe to relevant topics.

        Subscribes to ``orders.events.`` (fills + status) and
        ``market.`` (ticks). Short-circuits when the broker XPUB
        endpoint from the injected ``self.settings`` is not a real
        string (e.g., MagicMock in unit tests).
        """
        broker_addr = getattr(self.settings, "zmq_broker_xpub", None)
        if not isinstance(broker_addr, str) or not broker_addr:
            logger.info(
                "PlanExecutorService: no broker XPUB endpoint configured, "
                "skipping ZMQ subscriber setup"
            )
            return
        self._zmq_context = zmq.asyncio.Context()
        raw_sub_socket = self._zmq_context.socket(zmq.SUB)
        apply_hwm(raw_sub_socket, rcvhwm=HWM_ORDER_FLOW)
        logger.info("PlanExecutorService: connecting subscriber to broker {}", broker_addr)
        raw_sub_socket.connect(broker_addr)
        self._subscriber = ValidatedSubscriber(raw_sub_socket)
        self._subscriber.subscribe("orders.events.")
        live_prefixes = [f"market.{exchange}." for exchange in sorted(VALID_LIVE_TICK_EXCHANGES)]
        for prefix in live_prefixes:
            self._subscriber.subscribe(prefix)
        logger.info(
            "PlanExecutorService: subscribed to orders.events. and live market prefixes {}",
            live_prefixes,
        )

    def _setup_publisher(self) -> None:
        """Create ZMQ publisher for the ``plans.decisions.*`` topic family.

        Self-bootstrapped from ``settings.zmq_broker_xsub`` following
        the ``TraderCoordinator`` / ``SettingsService``
        pattern (see ``application/engine/trader.py:2428-2432`` and
        ``application/services/settings.py:232-236``). ``PlanExecutorService``
        does not receive a DI-injected publisher because
        ``process_manager/launcher.py:291`` instantiates processes via
        ``process_class(**validated_params)`` without a DI container.

        Short-circuits when ``zmq_broker_xsub`` is not a real string
        (MagicMock in unit tests), leaving ``self._publisher = None``.
        ``_log_decision`` tolerates this by skipping the publish step —
        the DB insert remains the source of truth (best-effort emit
        with fail-closed semantics).
        """
        broker_addr = getattr(self.settings, "zmq_broker_xsub", None)
        if not isinstance(broker_addr, str) or not broker_addr:
            logger.info(
                "PlanExecutorService: no broker XSUB endpoint configured, "
                "skipping plans.decisions.* publisher setup"
            )
            return
        if self._zmq_context is None:
            self._zmq_context = zmq.asyncio.Context()
        raw_pub_socket = self._zmq_context.socket(zmq.PUB)
        try:
            apply_hwm(raw_pub_socket, sndhwm=HWM_ORDER_FLOW)
            raw_pub_socket.connect(broker_addr)
        except Exception:
            with contextlib.suppress(Exception):
                raw_pub_socket.close()
            raise
        self._publisher = ValidatedPublisher(raw_pub_socket)
        logger.info("PlanExecutorService: connected publisher to broker {}", broker_addr)

    def _start_decision_outbox_drainer(self) -> None:
        """Start the background decision outbox retry loop when publishing is wired."""
        if self._publisher is None:
            return
        if self._decision_outbox_task is not None and not self._decision_outbox_task.done():
            return
        self._decision_outbox_task = asyncio.create_task(self._process_decision_outbox_loop())

    async def _stop_decision_outbox_drainer(self) -> None:
        """Cancel the decision outbox retry loop if it is running."""
        task = self._decision_outbox_task
        if task is None:
            return
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._decision_outbox_task = None

    async def _process_decision_outbox_loop(self) -> None:
        """Retry pending ``plans.decisions.*`` outbox rows until cancelled."""
        while True:
            await asyncio.sleep(_DECISION_OUTBOX_RETRY_INTERVAL_S)
            await self._drain_decision_outbox_once()

    async def _drain_decision_outbox_once(self) -> None:
        """Publish one batch of retry-ready plan-decision outbox rows."""
        if self._publisher is None:
            return
        now = datetime.now(UTC)
        try:
            rows = await self.repository.list_execution_plan_decision_outbox_ready(
                now,
                limit=_DECISION_OUTBOX_BATCH_SIZE,
            )
        except AttributeError:
            return
        except Exception as exc:
            logger.warning("Plan decision outbox drain read failed: {}", exc)
            return
        for row in rows:
            await self._publish_decision_outbox_row(row)

    async def _publish_decision_outbox_row(
        self,
        row: ExecutionPlanDecisionOutboxRow,
    ) -> None:
        """Publish one outbox row and transition it to sent or retry/failed."""
        if self._publisher is None:
            return
        try:
            await self._publisher.send_multipart(
                topic=row["topic"],
                payload=row["payload_json"].encode("utf-8"),
            )
        except Exception as exc:
            await self._schedule_decision_outbox_retry(
                public_id=row["public_id"],
                decision_public_id=row["decision_public_id"],
                plan_public_id=row["plan_public_id"],
                current_attempt_count=row["attempt_count"],
                error_reason=str(exc),
            )
            return
        await self._mark_decision_outbox_sent(
            public_id=row["public_id"],
            decision_public_id=row["decision_public_id"],
            plan_public_id=row["plan_public_id"],
        )

    async def _mark_decision_outbox_sent(
        self,
        *,
        public_id: str,
        decision_public_id: str,
        plan_public_id: str,
    ) -> None:
        """Mark a decision outbox row sent, logging but not raising failures."""
        now = datetime.now(UTC)
        try:
            applied = await self.repository.mark_execution_plan_decision_outbox_sent(
                public_id=public_id,
                transition_at=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence(_DECISION_OUTBOX_STREAM),
            )
        except AttributeError:
            return
        except Exception as exc:
            logger.warning(
                "failed to mark plans.decisions outbox sent"
                " plan_public_id={plan} decision_public_id={dec} outbox_public_id={outbox}"
                " err={err}",
                plan=plan_public_id,
                dec=decision_public_id,
                outbox=public_id,
                err=exc,
            )
            return
        if not applied:
            logger.info(
                "plans.decisions outbox sent transition skipped"
                " plan_public_id={plan} decision_public_id={dec} outbox_public_id={outbox}",
                plan=plan_public_id,
                dec=decision_public_id,
                outbox=public_id,
            )

    async def _schedule_decision_outbox_retry(
        self,
        *,
        public_id: str,
        decision_public_id: str,
        plan_public_id: str,
        current_attempt_count: int,
        error_reason: str,
    ) -> None:
        """Schedule retry or terminal failure for a failed decision outbox publish."""
        now = datetime.now(UTC)
        attempt_number = current_attempt_count + 1
        try:
            if attempt_number >= _DECISION_OUTBOX_GIVE_UP_AFTER_ATTEMPTS:
                applied = await self.repository.mark_execution_plan_decision_outbox_failed(
                    public_id=public_id,
                    transition_at=now,
                    session_id=self.tracker.session_id,
                    sequence_id=self.tracker.next_sequence(_DECISION_OUTBOX_STREAM),
                    error_reason=error_reason,
                )
            else:
                next_attempt_at = now + timedelta(
                    seconds=_decision_outbox_backoff_seconds(attempt_number)
                )
                applied = await self.repository.schedule_execution_plan_decision_outbox_retry(
                    public_id=public_id,
                    transition_at=now,
                    session_id=self.tracker.session_id,
                    sequence_id=self.tracker.next_sequence(_DECISION_OUTBOX_STREAM),
                    next_attempt_at=next_attempt_at,
                    error_reason=error_reason,
                )
        except AttributeError:
            return
        except Exception as exc:
            logger.warning(
                "failed to update plans.decisions outbox retry state"
                " plan_public_id={plan} decision_public_id={dec} outbox_public_id={outbox}"
                " err={err}",
                plan=plan_public_id,
                dec=decision_public_id,
                outbox=public_id,
                err=exc,
            )
            return
        if not applied:
            logger.info(
                "plans.decisions outbox retry transition skipped"
                " plan_public_id={plan} decision_public_id={dec} outbox_public_id={outbox}",
                plan=plan_public_id,
                dec=decision_public_id,
                outbox=public_id,
            )

    async def _load_recoverable_plans(self) -> list[ExecutionPlanRow]:
        """Restore committed protective children before settlement and tick registration."""
        rows = await self.repository.get_active_execution_plans()
        candidates = [
            row["public_id"]
            for row in rows
            if self._is_protective_plan(row)
            and (
                row["status"] == ExecutionPlanStatusEnum.ARMED
                or (
                    row["status"] == ExecutionPlanStatusEnum.ACTIVE
                    and not self._extract_child_ids(row["params"])
                )
            )
        ]
        if candidates and isinstance(self.repository, SQLAlchemyRepository):
            await self._complete_protective_dispatches(candidates)
            return await self.repository.get_active_execution_plans()
        return rows

    async def _complete_protective_dispatches(self, plan_ids: list[str]) -> None:
        """Use the same locked activation for a new close and restart recovery."""
        await recover_protective_children(
            self.repository,
            plan_ids,
            self.tracker.session_id,
            lambda: self.tracker.next_sequence("plan_transitions"),
        )

    async def _recover_plans(self) -> None:
        """Load all actionable plans from DB and instantiate evaluators.

        For plans recovered in ``cancel_requested`` status with no
        outstanding cancel ``trade_commands`` row, re-emit the cancel
        command. This closes the gap where a cancel route crashed
        between the plan transition and the command insert, leaving the
        plan stranded in ``cancel_requested`` forever.

        Bulk-loads all latest plan checkpoints in one round-trip per
        ``_PLAN_CHECKPOINT_LOOKUP_CHUNK_SIZE`` plans via
        :py:meth:`~snapper.data.repository.SQLAlchemyRepository.get_latest_checkpoints_for_plans`
        — replaces the per-plan
        :py:meth:`~snapper.data.repository.SQLAlchemyRepository.get_latest_plan_checkpoint`
        N+1 that previously dominated startup latency for operators
        with 100+ active plans.
        """
        rows = await self._load_recoverable_plans()
        unsettled_rows: list[ExecutionPlanRow] = []
        for row in rows:
            plan_type = row["plan_type"]
            if plan_type not in _EVALUATOR_REGISTRY:
                logger.warning(
                    "No evaluator for plan_type={}, skipping plan {}",
                    plan_type,
                    row["public_id"],
                )
                continue
            if self._auto_settle_recovered_plans_enabled() and await self._settle_recovered_plan(
                row
            ):
                continue
            unsettled_rows.append(row)
        recoverable_pids = [row["public_id"] for row in unsettled_rows]
        checkpoints_by_pid = await self.repository.get_latest_checkpoints_for_plans(
            recoverable_pids
        )
        recovery_time = datetime.now(UTC)
        for row in unsettled_rows:
            await self._recover_single_plan(
                row,
                checkpoints_by_pid.get(row["public_id"]),
                recovery_time,
            )
        logger.info("Recovered {} plans from DB", len(self.plans))

    async def _recover_single_plan(
        self,
        row: ExecutionPlanRow,
        checkpoint: ExecutionPlanCheckpointRow | None,
        recovery_time: datetime,
    ) -> None:
        """Restore one recovered plan, preserving pending cancels and linked children."""
        evaluator = _EVALUATOR_REGISTRY[row["plan_type"]]()
        if checkpoint is not None:
            self._last_checkpoint_signatures[row["public_id"]] = (
                copy.deepcopy(checkpoint["state"]),
                checkpoint["last_venue_event_id"],
            )
            evaluator.restore_from_checkpoint(row, checkpoint["state"])
            self._watermarks[row["public_id"]] = checkpoint["last_venue_event_id"]
            self._last_tick_timestamps[row["public_id"]] = checkpoint["last_tick_timestamp"]
        if row["status"] == ExecutionPlanStatusEnum.CANCEL_REQUESTED:
            self._register_child_tracking_plan(row, evaluator)
            await self._reemit_stranded_cancel(row)
            return
        if (
            row["status"] == ExecutionPlanStatusEnum.ACTIVE
            and self._is_protective_plan(row)
            and self._extract_child_ids(row.get("params") or {})
        ):
            self._register_child_tracking_plan(row, evaluator)
            return
        await self.register_plan_verified(
            row,
            evaluator,
            as_of=recovery_time,
            trigger="recovery",
        )

    def _auto_settle_recovered_plans_enabled(self) -> bool:
        """Return True only when automatic recovery settlement is explicitly enabled.

        Returns:
            True when `settings.plan_recovery_auto_settle_enabled` is `True`.
        """
        return getattr(self.settings, "plan_recovery_auto_settle_enabled", False) is True

    async def _settle_recovered_plan(self, row: ExecutionPlanRow) -> bool:
        """Settle an actionable plan on startup when its child is terminal.

        Args:
            row: Recovered actionable execution plan row.

        Returns:
            True when the plan was settled to a terminal status and must not
            be registered in memory, False otherwise.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        try:
            decision = await inspect_plan_settlement(self.repository, row)
        except Exception as exc:
            logger.error(
                "PlanExecutorService: recovery settlement check failed for plan {}: {}",
                row["public_id"],
                exc,
            )
            return False
        if isinstance(decision, PlanSettlementSkipped):
            if decision.skip_code == "plan_link_mismatch":
                logger.warning(
                    "PlanExecutorService: recovery settlement skipped for plan {} ({})",
                    row["public_id"],
                    decision.detail,
                )
            return False
        now = datetime.now(UTC)
        try:
            settled = await settle_single_recovered_plan(
                self.repository,
                decision,
                settled_at=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_status"),
            )
        except Exception as exc:
            logger.error(
                "PlanExecutorService: failed to settle recovered plan {} to {}: {}",
                row["public_id"],
                decision.target_status,
                exc,
            )
            return False
        if not settled:
            return False
        logger.info(
            "PlanExecutorService: settled recovered plan {} ({} -> {})",
            row["public_id"],
            row["status"],
            decision.target_status,
        )
        return True

    async def _reemit_stranded_cancel(self, plan: ExecutionPlanRow) -> None:
        """Re-emit a cancel TradeCommand for a stranded cancel_requested plan.

        A plan can end up in ``cancel_requested`` with no matching
        cancel command if the REST cancel route crashed after the
        status transition but before the command insert (or if the
        compensating ``failed`` transition also failed). On startup we
        re-emit the cancel so the venue adapter still sees it.

        Guards:
            - Skipped if ``child_client_order_id`` / ``native_instrument``
              are not stamped in plan params (legacy or test rows).
            - Skipped if the repository lookup maps the child id to a
              different plan than the one we recovered (corrupt /
              misstamped child id — do not emit a cancel for the wrong
              plan).
            - Skipped if a non-terminal cancel command already exists
              for this child id, so this is idempotent across restarts
              while the plan is still ``cancel_requested``.
            - Exact pre-venue-refused children settle only as a complete plan;
              mixed-plan skips are locked and rechecked, and every settlement
              refusal falls back to a fresh all-child venue-cancel pass.

        Args:
            plan: Recovered plan row in ``cancel_requested`` status.

        Performance: The child->parent plan lookup is now
        batched via :meth:`Repository.get_plan_public_ids_for_client_order_ids`
        once per plan instead of one round-trip per child id. Wide
        plans (10-100 children) used to issue that many sequential
        SELECTs on startup; the batched ``IN`` query keeps recovery
        cost flat regardless of child count.

        Degradation: when the batched lookup raises (transient DB
        error), the legacy per-child behavior is preserved — every
        child falls back to its own single-row lookup so one bad
        batch does not skip the entire plan's recovery.
        """
        params = plan.get("params") or {}
        child_order_ids = self._extract_child_ids(params)
        if not child_order_ids:
            return
        raw_native = params.get("native_instrument")
        native_instrument = (
            raw_native if isinstance(raw_native, str) and raw_native.strip() else None
        )
        now = datetime.now(UTC)
        candidates = await self._safe_unplaced_stranded_candidates(plan, child_order_ids)
        if len(candidates) == len(child_order_ids) and await self._settle_safe_unplaced_plan(
            plan, now
        ):
            return
        if len(candidates) == len(child_order_ids):
            try:
                reloaded = await self.repository.get_execution_plan(
                    plan["public_id"], as_of=datetime.now(UTC)
                )
            except Exception as exc:
                logger.error(
                    "Stranded cancel settlement fallback reload failed for {}: {}",
                    plan["public_id"],
                    exc,
                )
                reloaded = plan
            if reloaded is None or reloaded["status"] != ExecutionPlanStatusEnum.CANCEL_REQUESTED:
                return
            plan = reloaded
            params = plan.get("params") or {}
            child_order_ids = self._extract_child_ids(params)
            if not child_order_ids:
                return
            reloaded_native = params.get("native_instrument")
            native_instrument = (
                reloaded_native
                if isinstance(reloaded_native, str) and reloaded_native.strip()
                else None
            )
            candidates = {}
            now = datetime.now(UTC)
        safe_unplaced = (
            set() if not candidates else await self._locked_safe_unplaced_children(candidates)
        )
        await self._reemit_stranded_children(
            plan, child_order_ids, native_instrument, safe_unplaced, now
        )

    async def _safe_unplaced_stranded_candidates(
        self, plan: ExecutionPlanRow, child_order_ids: list[str]
    ) -> dict[str, PlanSettlementCandidate]:
        """Classify all children independently with the real settlement inspector.

        Args:
            plan: Recovered cancel-requested plan.
            child_order_ids: Every child id stamped on the plan.

        Returns:
            Single-child candidates for exactly matched local refusal shapes.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return {}
        candidates: dict[str, PlanSettlementCandidate] = {}
        for child_client_order_id in child_order_ids:
            params = dict(plan.get("params") or {})
            params["child_client_order_id"] = child_client_order_id
            params["child_client_order_ids"] = [child_client_order_id]
            single_child_plan = cast(ExecutionPlanRow, {**plan, "params": params})
            try:
                decision = await inspect_plan_settlement(self.repository, single_child_plan)
            except Exception as exc:
                logger.warning(
                    "Stranded cancel classification failed for plan {} child {}: {}",
                    plan["public_id"],
                    child_client_order_id,
                    exc,
                )
                continue
            if (
                not isinstance(decision, PlanSettlementSkipped)
                and len(decision.children) == 1
                and decision.children[0].command_status == TradeCommandStatusEnum.FAILED
            ):
                candidates[child_client_order_id] = decision
        return candidates

    async def _locked_safe_unplaced_children(
        self, candidates: Mapping[str, PlanSettlementCandidate]
    ) -> set[str]:
        """Lock and recheck each preliminary mixed-plan skip, failing to re-emit.

        Args:
            candidates: Preliminary single-child candidates keyed by client order id.

        Returns:
            Child ids whose evidence remained exact under the settlement locks.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return set()
        verified: set[str] = set()
        for child_client_order_id, candidate in candidates.items():
            try:
                if await verify_plan_child_settlement_candidate(self.repository, candidate):
                    verified.add(child_client_order_id)
            except Exception as exc:
                logger.warning(
                    "Stranded cancel locked recheck failed for plan {} child {}: {}",
                    candidate.plan_public_id,
                    child_client_order_id,
                    exc,
                )
        return verified

    async def _settle_safe_unplaced_plan(self, plan: ExecutionPlanRow, now: datetime) -> bool:
        """CAS-settle an exactly refused plan, returning False on any refusal.

        Args:
            plan: Plan whose children all passed preliminary classification.
            now: Terminal transition timestamp.

        Returns:
            True only when the locked evidence recheck and settlement commit succeed.
        """
        reason_code = "stranded_cancel_create_failed"
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return False
        try:
            decision = await inspect_plan_settlement(repository, plan)
            if isinstance(decision, PlanSettlementSkipped) or any(
                child.command_status != TradeCommandStatusEnum.FAILED for child in decision.children
            ):
                return False
            settled = await settle_single_recovered_plan(
                repository,
                decision,
                settled_at=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_status"),
            )
        except Exception as exc:
            logger.warning(
                "PlanExecutorService: stranded cancel settlement refused for plan {} "
                "reason_code={}: {}",
                plan["public_id"],
                reason_code,
                exc,
            )
            return False
        if not settled:
            logger.warning(
                "PlanExecutorService: stranded cancel settlement lost plan version race "
                "for plan {} reason_code={}",
                plan["public_id"],
                reason_code,
            )
            return False
        self._unregister_plan(plan["public_id"])
        logger.info(
            "PlanExecutorService: settled safe-unplaced stranded plan {} reason_code={}",
            plan["public_id"],
            reason_code,
        )
        return True

    async def _reemit_stranded_children(
        self,
        plan: ExecutionPlanRow,
        child_order_ids: list[str],
        native_instrument: str | None,
        safe_unplaced: set[str],
        now: datetime,
    ) -> None:
        """Run the normal recovery path for every child not locked as safe.

        Args:
            plan: Current cancel-requested plan.
            child_order_ids: Current child ids to process.
            native_instrument: Stamped venue symbol from plan params, or None to
                resolve from the durable linked child create command.
            safe_unplaced: Children whose exact evidence survived locked recheck.
            now: Shared recovery timestamp.
        """
        linked_plan_map = await self._resolve_child_plan_links(plan, child_order_ids, now)
        for child_client_order_id in child_order_ids:
            if child_client_order_id in safe_unplaced:
                continue
            linked_plan_id = linked_plan_map.get(child_client_order_id)
            await self._reemit_single_stranded_cancel(
                plan, child_client_order_id, native_instrument, linked_plan_id, now
            )

    async def _resolve_child_plan_links(
        self,
        plan: ExecutionPlanRow,
        child_order_ids: list[str],
        now: datetime,
    ) -> dict[str, str | None]:
        """Resolve each child client_order_id to its linked plan public id.

        Prefers a single batched repository call. If the
        batched call fails, falls back to per-child single-row
        lookups so one transient DB error does not skip the whole
        plan's recovery — matching the legacy per-child fail-soft
        contract.
        """
        try:
            batched = await self.repository.get_plan_public_ids_for_client_order_ids(
                child_order_ids, as_of=now
            )
        except Exception as exc:
            logger.warning(
                "Stranded cancel batched plan lookup failed for {} ({}); "
                "falling back to per-child lookups",
                plan["public_id"],
                exc,
            )
            return await self._resolve_child_plan_links_individually(plan, child_order_ids, now)
        return {cid: batched.get(cid) for cid in child_order_ids}

    async def _resolve_child_plan_links_individually(
        self,
        plan: ExecutionPlanRow,
        child_order_ids: list[str],
        now: datetime,
    ) -> dict[str, str | None]:
        """Per-child single-row plan lookup fallback for batch failures."""
        result: dict[str, str | None] = {}
        for cid in child_order_ids:
            try:
                result[cid] = await self.repository.get_plan_public_id_for_client_order_id(
                    cid, as_of=now
                )
            except Exception as exc:
                logger.error(
                    "Stranded cancel per-child plan lookup failed for {} child {}: {}",
                    plan["public_id"],
                    cid,
                    exc,
                )
                result[cid] = None
        return result

    def _extract_child_ids(self, params: Mapping[str, object]) -> list[str]:
        """Extract all child client order IDs from plan params.

        Unions both the list format (child_client_order_ids) and the
        legacy single-string format (child_client_order_id) so that
        mixed-format plans (upgraded mid-lifecycle) never lose IDs.

        Args:
            params: Plan params mapping.

        Returns:
            Deduplicated list of child client order ID strings (may be empty).
        """
        return extract_plan_child_ids(params)

    async def _insert_stranded_cancel_if_supported(
        self, row: TradeCommandInsertRow, plan: ExecutionPlanRow
    ) -> bool:
        """Insert a stranded cancel under the plan row lock when supported by the repository."""
        if isinstance(self.repository, SQLAlchemyRepository):
            require_live_halt_clear = bool(
                (plan.get("params") or {}).get(OAUTH_LIVE_HALT_FENCE_PARAM)
            )
            await self.repository.insert_plan_cancel_command_if_absent(
                plan_public_id=plan["public_id"],
                row=row,
                require_live_halt_clear=require_live_halt_clear,
            )
            return True
        return False

    async def _emit_trade_command(
        self,
        row: TradeCommandInsertRow,
        *,
        plan: ExecutionPlanRow,
        previous: TradeCommandRow | None = None,
        dedup_under_plan_lock: bool = False,
    ) -> ExecutionPlanRow | None:
        """Check executable child terms and persist the plan creator's attribution."""
        command_type = row["command_type"]
        exchange = row["exchange"]
        user_public_id = plan.get("created_by_user_id")
        if command_type != "cancel":
            row["user_public_id"] = user_public_id
        if self._caps_enforcer is None:
            if command_type != "cancel" and exchange != ExchangeEnum.PAPER:
                raise CapsViolationError(
                    LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, detail="Live caps enforcer unavailable"
                )
            if not (
                dedup_under_plan_lock and await self._insert_stranded_cancel_if_supported(row, plan)
            ):
                await self.repository.insert_trade_command(row, ownership=None)
            return None
        instrument_id = (
            plan.get("instrument_public_id")
            if command_type == "cancel" or exchange == ExchangeEnum.PAPER
            else await self.repository.get_instrument_public_id_by_symbol(
                row["instrument"], exchange, datetime.now(UTC)
            )
        )
        price = row.get("price")
        submission = TradeCommandSubmission(
            user_public_id=user_public_id,
            operator_public_id=plan.get("operator_public_id"),
            wallet_public_id=plan.get("wallet_public_id"),
            instrument_public_id=instrument_id,
            command_type=command_type,
            side=row.get("side"),
            order_type=row.get("order_type"),
            quantity=Decimal(str(row["quantity"])),
            price=None if price is None else Decimal(str(price)),
            source_surface="strategy",
            idempotency_key=row.get("idempotency_key"),
            execution_exchange=exchange,
            round_to_lot=True,
            leverage=row.get("leverage"),
            reduce_only=row.get("reduce_only", False),
            is_protective_close=command_type != "cancel" and self._is_protective_plan(plan),
            plan_public_id=plan.get("public_id"),
            client_order_id=row.get("client_order_id"),
        )
        guard = (
            self._caps_enforcer.guard
            if user_public_id is not None
            else self._caps_enforcer.guard_service_principal
        )
        async with guard(submission) as caps_guard:
            row["submitted_notional_usd"] = caps_guard.submitted_notional_usd
            row["quantity"] = caps_guard.executable_quantity or row["quantity"]
            exemption = pending_cap_exemption(caps_guard)
            if previous is not None:
                replaced = await self._replace_protective_child(
                    previous, row, cap_exemption=exemption
                )
                if exemption is not None:
                    caps_guard.mark_exemption_audited()
                return replaced
            if not (
                dedup_under_plan_lock and await self._insert_stranded_cancel_if_supported(row, plan)
            ):
                if exemption is None:
                    await insert_wallet_admitted_command(self.repository, row)
                else:
                    await insert_wallet_admitted_command(
                        self.repository, row, cap_exemption=exemption
                    )
                    caps_guard.mark_exemption_audited()
        return None

    async def _replace_protective_child(
        self,
        previous: TradeCommandRow,
        row: TradeCommandInsertRow,
        *,
        cap_exemption: PendingCapExemption | None = None,
    ) -> ExecutionPlanRow | None:
        """Use the same wallet admission inside the atomic plan replacement."""
        repository = self.repository
        admission = (
            wallet_command_admission(repository, row)
            if cap_exemption is None
            else wallet_command_admission(repository, row, cap_exemption=cap_exemption)
        )
        if not isinstance(repository, SQLAlchemyRepository) or admission is None:
            return None
        try:
            return await replace_refused_protective_child(
                repository, previous, row, admission, self.tracker.next_sequence("plan_commands")
            )
        except LiveSubmitRefusalError as exc:
            await persist_margin_residual_refusal_if_applicable(repository, row, exc)
            raise CapsViolationError(exc.refusal_reason) from exc
        except OrderResolutionRefusalError as exc:
            raise CapsViolationError(exc.refusal_reason, detail=exc.detail) from exc

    async def _stranded_cancel_target_ended(
        self, plan: ExecutionPlanRow, child_client_order_id: str
    ) -> bool:
        """Return whether a stranded cancel must not be re-emitted for this child.

        Item G2b: a child whose create or submit command ended
        ``cancelled``, ``filled`` or ``expired`` with venue evidence (the
        same rule the reconciliation loop retires cancels on) gets no new
        cancel. Other children retain their existing behavior. A raising lookup
        is logged as an error and preserves the venue-cancel path.

        Args:
            plan: Recovered plan row in cancel_requested status.
            child_client_order_id: Child order the cancel would target.

        Returns:
            True when the cancel must not be re-emitted.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        try:
            target = await self.repository.get_active_create_command_by_client_order_id(
                child_client_order_id, plan["exchange"]
            )
            ended_at = (
                None
                if target is None
                else await target_end_time(self.repository, target["status"], child_client_order_id)
            )
        except Exception as exc:
            logger.error(
                "Stranded cancel target lookup failed for plan {} child {}: {}",
                plan["public_id"],
                child_client_order_id,
                exc,
            )
            return False
        if target is None or ended_at is None:
            return False
        logger.info(
            "PlanExecutorService: stranded cancel not re-emitted for plan {}: child {} "
            "already ended {}",
            plan["public_id"],
            child_client_order_id,
            target["status"],
        )
        return True

    async def _stranded_cancel_pending_state(
        self, child_client_order_id: str, now: datetime
    ) -> tuple[bool, TradeCommandRow | None]:
        """Separate healthy pending cancels from hydratable awaiting-target rows.

        Args:
            child_client_order_id: Child whose cancel commands are inspected.
            now: Temporal point for active-version selection.

        Returns:
            `(deduplicate, unresolved_row)` for the recovery caller.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return (
                await self.repository.has_pending_cancel_command(child_client_order_id, as_of=now),
                None,
            )
        pending = await self.repository.get_pending_cancel_command_for_client_order_id(
            child_client_order_id, now
        )
        if pending is None:
            return False, None
        unresolved = pending["status"] == TradeCommandStatusEnum.AWAITING_TARGET
        return not unresolved, pending if unresolved else None

    async def _resolve_stranded_cancel_instrument(
        self,
        plan: ExecutionPlanRow,
        child_client_order_id: str,
        native_instrument: str | None,
    ) -> str | None:
        """Resolve the execution symbol for a stranded cancel from params or durable child lineage."""
        if native_instrument is not None:
            return native_instrument
        try:
            create_cmd = await self.repository.get_active_create_command_by_client_order_id(
                child_client_order_id, plan["exchange"]
            )
        except Exception as exc:
            logger.warning(
                "Stranded cancel create-command lookup failed for plan {} child {}: {}",
                plan["public_id"],
                child_client_order_id,
                exc,
            )
            return None
        if (
            create_cmd is None
            or create_cmd["plan_public_id"] != plan["public_id"]
            or create_cmd["exchange"] != plan["exchange"]
            or create_cmd["mode"] != plan["mode"]
        ):
            return None
        cmd_instrument = create_cmd["instrument"]
        return (
            cmd_instrument if isinstance(cmd_instrument, str) and cmd_instrument.strip() else None
        )

    def _build_stranded_cancel_row(
        self,
        plan: ExecutionPlanRow,
        child_client_order_id: str,
        instrument: str,
        exchange_order_id: str | None,
        now: datetime,
    ) -> TradeCommandInsertRow:
        """Build one cancel TradeCommandInsertRow tied to a durable child and target."""
        params = plan.get("params") or {}
        row: dict[str, Any] = {
            "command_type": "cancel",
            "shard_key": plan["shard_key"],
            "exchange": plan["exchange"],
            "instrument": instrument,
            "mode": plan["mode"],
            "strategy_id": plan["plan_type"],
            "client_order_id": child_client_order_id,
            "venue_client_id": child_client_order_id,
            "side": plan["side"],
            "order_type": core_order_type_from_plan_params(params),
            "quantity": plan["total_quantity"],
            "price": params.get("price"),
            "leverage": params.get("leverage"),
            "reduce_only": False,
            "status": (
                TradeCommandStatusEnum.CREATED
                if exchange_order_id
                else TradeCommandStatusEnum.AWAITING_TARGET
            ),
            "created_at": now,
            "correlation_id": plan["public_id"],
            "session_id": self.tracker.session_id,
            "sequence_id": self.tracker.next_sequence("plan_stranded_cancels"),
            "timestamp": now,
            "wallet_public_id": plan["wallet_public_id"] or "",
            "operator_public_id": plan["operator_public_id"],
            "user_public_id": None,
            "plan_public_id": plan["public_id"],
            "exchange_order_id": exchange_order_id,
        }
        return cast(TradeCommandInsertRow, row)

    async def _reemit_single_stranded_cancel(
        self,
        plan: ExecutionPlanRow,
        child_client_order_id: str,
        native_instrument: str | None,
        linked_plan_id: str | None,
        now: datetime,
    ) -> None:
        """Re-emit a cancel command for a single child order.

        Args:
            plan: Recovered plan row in cancel_requested status.
            child_client_order_id: Child order to cancel.
            native_instrument: Stamped venue symbol for the cancel command, or
                ``None`` to resolve from the durable linked child create row.
            linked_plan_id: Pre-resolved plan public id for this child
                from the batched lookup, or ``None`` when the
                child does not link to any plan-stamped create command.
            now: Bus timestamp shared with the parent batch so all
                children in one recovery sweep see the same temporal
                point.
        """
        if linked_plan_id is None or linked_plan_id != plan["public_id"]:
            logger.warning(
                "PlanExecutorService: stranded cancel skipped for plan {} "
                "(child {} links to plan {})",
                plan["public_id"],
                child_client_order_id,
                linked_plan_id,
            )
            return
        try:
            already_pending, unresolved_cancel = await self._stranded_cancel_pending_state(
                child_client_order_id, now
            )
        except Exception as exc:
            logger.error(
                "Stranded cancel dedup lookup failed for plan {}: {}",
                plan["public_id"],
                exc,
            )
            return
        if already_pending:
            logger.info(
                "PlanExecutorService: cancel already pending for plan {} child {}, skipping",
                plan["public_id"],
                child_client_order_id,
            )
            return
        if await self._stranded_cancel_target_ended(plan, child_client_order_id):
            return
        if unresolved_cancel is not None:
            stamp = CancelHydrationStamp(
                bus_time=datetime.now(UTC),
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_stranded_cancels"),
            )
            await resolve_and_hydrate_awaiting_target_cancel(
                cast(SQLAlchemyRepository, self.repository),
                unresolved_cancel,
                stamp,
            )
            return
        resolved_instrument = await self._resolve_stranded_cancel_instrument(
            plan, child_client_order_id, native_instrument
        )
        if resolved_instrument is None:
            logger.warning(
                "PlanExecutorService: stranded cancel skipped for plan {} child {} "
                "(no proven execution instrument)",
                plan["public_id"],
                child_client_order_id,
            )
            return
        try:
            exchange_order_id = await cancel_target_exchange_order_id(
                cast(CancelTargetIdentityReader, self.repository),
                child_client_order_id,
                plan["exchange"],
                now,
            )
        except Exception as exc:
            logger.error("Stranded cancel venue lookup failed for {}: {}", plan["public_id"], exc)
            exchange_order_id = None
        row = self._build_stranded_cancel_row(
            plan, child_client_order_id, resolved_instrument, exchange_order_id, now
        )
        try:
            await self._emit_trade_command(row, plan=plan, dedup_under_plan_lock=True)
            logger.info(
                "PlanExecutorService: re-emitted stranded cancel for plan {} child {}",
                plan["public_id"],
                child_client_order_id,
            )
        except Exception as exc:
            logger.error("Stranded cancel re-emit failed for plan {}: {}", plan["public_id"], exc)

    @staticmethod
    def _validate_plan_native_instrument(row: ExecutionPlanRow) -> str | PlanRouteRefusal:
        """Require a non-empty canonical symbol string on tick-routed plan rows."""
        params = row.get("params") or {}
        raw_native = params.get("native_instrument")
        if isinstance(raw_native, str) and raw_native.strip():
            return raw_native
        reported_value: str | int | float | bool | None = (
            raw_native
            if isinstance(raw_native, (str, int, float, bool)) or raw_native is None
            else type(raw_native).__name__
        )
        return PlanRouteRefusal(
            error_code="invalid_plan_native_instrument",
            message=(
                f"Plan {row['public_id']} params.native_instrument must be a non-empty "
                f"canonical symbol string, got {raw_native!r}."
            ),
            details={
                "plan_public_id": row["public_id"],
                "instrument_public_id": row["instrument_public_id"],
                "plan_native_instrument": reported_value,
            },
        )

    @staticmethod
    def _plan_tick_route_query(
        row: ExecutionPlanRow,
        native_instrument: str,
        as_of: datetime,
    ) -> PlanTickRouteQuery:
        """Build a tick-route verification query from one execution plan row."""
        params = row.get("params") or {}
        raw_source = params.get("source_exchange")
        params_source = (
            raw_source
            if isinstance(raw_source, str)
            else (str(raw_source) if raw_source is not None else None)
        )
        return PlanTickRouteQuery(
            instrument_public_id=row["instrument_public_id"],
            exchange=row["exchange"],
            mode=row["mode"],
            as_of=as_of,
            native_instrument=native_instrument,
            params_source_exchange=params_source,
        )

    async def _resolve_and_verify_plan_route(
        self,
        row: ExecutionPlanRow,
        *,
        as_of: datetime,
    ) -> ResolvedPlanTickRoute | PlanRouteRefusal | None:
        """Verify mode/venue consistency, stamped symbol, and authoritative tick routing."""
        mode_refusal = validate_plan_mode_venue(row["mode"], row["exchange"])
        if mode_refusal is not None:
            return mode_refusal
        if not is_tick_routed_plan_type(row["plan_type"]):
            return None
        native_or_refusal = self._validate_plan_native_instrument(row)
        if isinstance(native_or_refusal, PlanRouteRefusal):
            return native_or_refusal
        return await resolve_plan_tick_route(
            self.repository,
            self._plan_tick_route_query(row, native_or_refusal, as_of),
        )

    async def _fail_unroutable_plan(
        self,
        row: ExecutionPlanRow,
        refusal: PlanRouteRefusal,
        *,
        trigger: str,
    ) -> None:
        """Fail a plan explicitly when its mode/venue, feed source, or product is unsafe."""
        public_id = row["public_id"]
        error_text = refusal.format_error()
        logger.error(
            "PlanExecutorService: failing unroutable plan {} on {}: {}",
            public_id,
            trigger,
            error_text,
        )
        self._unregister_plan(public_id)
        await self._report_lost_stop(row, refusal.error_code)
        now = datetime.now(UTC)
        try:
            await self.repository.update_execution_plan_status(
                public_id=public_id,
                new_status=ExecutionPlanStatusEnum.FAILED,
                bus_time=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_status"),
                last_error=error_text,
                completed_at=now,
                last_evaluated_at=now,
            )
        except Exception as exc:
            logger.error(
                "PlanExecutorService: failed to persist FAILED status for unroutable plan {}: {}",
                public_id,
                exc,
            )
            return
        await self._log_decision(
            plan_public_id=public_id,
            decision_type="plan_route_failed",
            trigger_type=trigger,
            reason=error_text,
            importance="action",
            evidence=refusal.to_http_detail(),
            new_status=ExecutionPlanStatusEnum.FAILED,
        )

    async def register_plan_verified(
        self,
        row: ExecutionPlanRow,
        evaluator: PlanEvaluator,
        *,
        as_of: datetime | None = None,
        trigger: str = "registration",
    ) -> bool:
        """Verify authoritative feed routing and product safety before registering a plan.

        Args:
            row: Execution plan row to register.
            evaluator: Evaluator instance for this plan.
            as_of: Snapshot time for active instrument/source resolution; defaults
                to current UTC time.
            trigger: Audit trigger label (e.g. ``"recovery"``, ``"registration"``).

        Returns:
            True when the plan was safely registered; False when it failed
            verification and was transitioned to ``failed``.
        """
        check_time = as_of or datetime.now(UTC)
        outcome = await self._resolve_and_verify_plan_route(row, as_of=check_time)
        if isinstance(outcome, PlanRouteRefusal):
            await self._fail_unroutable_plan(row, outcome, trigger=trigger)
            return False
        self._register_plan(row, evaluator, tick_route=outcome)
        return True

    @staticmethod
    def _validate_register_plan_inputs(
        row: ExecutionPlanRow,
        tick_route: ResolvedPlanTickRoute | None,
    ) -> None:
        """Enforce mode/venue and paper feed-route preconditions before in-memory install."""
        mode_refusal = validate_plan_mode_venue(row["mode"], row["exchange"])
        if mode_refusal is not None:
            raise ValueError(mode_refusal.format_error())
        if tick_route is None:
            if is_tick_routed_plan_type(row["plan_type"]) and row["exchange"] == ExchangeEnum.PAPER:
                raise ValueError(
                    "paper_source_feed_unavailable: paper tick-routed plans require a verified tick_route"
                )
            return
        if tick_route.execution_exchange != row["exchange"] or tick_route.mode != row["mode"]:
            raise ValueError(
                "inconsistent_mode_venue: tick_route execution target disagrees with plan row"
            )
        raw_native = (row.get("params") or {}).get("native_instrument")
        if not isinstance(raw_native, str) or raw_native != tick_route.native_instrument:
            raise ValueError(
                "invalid_plan_native_instrument: plan params.native_instrument disagrees with tick_route"
            )

    def _register_child_tracking_plan(
        self,
        row: ExecutionPlanRow,
        evaluator: PlanEvaluator,
    ) -> None:
        """Install a plan for child order tracking/cancellation without tick routing."""
        public_id = row["public_id"]
        if public_id in self._registered_symbol_keys:
            self._remove_symbol_index_entry(public_id, self._registered_symbol_keys.pop(public_id))
        self._registered_route_bindings.pop(public_id, None)
        self.plans[public_id] = row
        self.evaluators[public_id] = evaluator
        self._plan_locks[public_id] = asyncio.Lock()
        params = row.get("params") or {}
        for cid in self._extract_child_ids(params):
            self._client_order_id_index[cid] = public_id

    def _register_plan(
        self,
        row: ExecutionPlanRow,
        evaluator: PlanEvaluator,
        *,
        tick_route: ResolvedPlanTickRoute | None = None,
    ) -> None:
        """Install ``row``/``evaluator`` in memory and index by child order id and feed key.

        Args:
            row: Plan row to register.
            evaluator: Evaluator instance for this plan.
            tick_route: Pre-verified authoritative feed route for tick-driven plans.

        Raises:
            ValueError: If mode/venue are inconsistent or a paper tick-routed plan
                is registered without a verified ``tick_route``.
        """
        self._validate_register_plan_inputs(row, tick_route)
        public_id = row["public_id"]
        if public_id in self._registered_symbol_keys:
            self._remove_symbol_index_entry(public_id, self._registered_symbol_keys.pop(public_id))
        self.plans[public_id] = row
        self.evaluators[public_id] = evaluator
        self._plan_locks[public_id] = asyncio.Lock()
        params = row.get("params") or {}
        for cid in self._extract_child_ids(params):
            self._client_order_id_index[cid] = public_id
        if tick_route is not None:
            self._runtime_symbol_index.setdefault(tick_route.route_key, set()).add(public_id)
            self._registered_symbol_keys[public_id] = tick_route.route_key
            self._registered_route_bindings[public_id] = tick_route
            return
        self._registered_route_bindings.pop(public_id, None)
        native_instrument = params.get("native_instrument")
        if isinstance(native_instrument, str) and row["exchange"] != ExchangeEnum.PAPER:
            key = f"{row['exchange']}:{native_instrument}"
            self._runtime_symbol_index.setdefault(key, set()).add(public_id)
            self._registered_symbol_keys[public_id] = key

    def _remove_symbol_index_entry(self, public_id: str, key: str) -> None:
        """Remove one plan id from ``_runtime_symbol_index`` and prune empty buckets."""
        plan_ids = self._runtime_symbol_index.get(key)
        if plan_ids is not None:
            plan_ids.discard(public_id)
            if not plan_ids:
                del self._runtime_symbol_index[key]

    def _unregister_plan(self, public_id: str) -> None:
        """Drop a plan from the in-memory registry and its indexes."""
        row = self.plans.pop(public_id, None)
        self.evaluators.pop(public_id, None)
        self._watermarks.pop(public_id, None)
        self._last_tick_timestamps.pop(public_id, None)
        self._last_checkpoint_signatures.pop(public_id, None)
        self._plan_locks.pop(public_id, None)
        self._halt_retry_state.pop(public_id, None)
        self._stop_notices.pop(public_id, None)
        for handler in ("on_tick", "on_clock"):
            self._evaluator_error_counts.pop((public_id, handler), None)
            self._evaluator_error_alerted_at.pop((public_id, handler), None)
        self._registered_route_bindings.pop(public_id, None)
        registered_key = self._registered_symbol_keys.pop(public_id, None)
        if registered_key is not None:
            self._remove_symbol_index_entry(public_id, registered_key)
        if row is not None:
            params = row.get("params") or {}
            for cid in self._extract_child_ids(params):
                self._client_order_id_index.pop(cid, None)

    def _get_plan_lock(self, public_id: str) -> asyncio.Lock:
        """Return the per-plan asyncio.Lock, creating it if needed."""
        lock = self._plan_locks.get(public_id)
        if lock is None:
            lock = asyncio.Lock()
            self._plan_locks[public_id] = lock
        return lock

    async def _load_manual_plan_for_child(self, client_order_id: str) -> None:
        """Index a manual plan created after startup before handling its child event.

        REST persists manual commands independently of this process. Resolve
        their durable child link on the first event so a fill or local dispatch
        expiry cannot miss a plan absent from the startup recovery snapshot.
        Manual evaluators carry no checkpoint state and emit no new commands.
        """
        if client_order_id in self._client_order_id_index:
            return
        now = datetime.now(UTC)
        plan_public_id = await self.repository.get_plan_public_id_for_client_order_id(
            client_order_id, as_of=now
        )
        if plan_public_id is None:
            return
        plan = await self.repository.get_execution_plan(plan_public_id, as_of=now)
        if (
            plan is None
            or plan["plan_type"] != "manual_once"
            or plan["status"] in _TERMINAL_STATUSES
        ):
            return
        self._register_plan(plan, ManualOnceEvaluator())

    async def _transition_plan(
        self,
        plan_public_id: str,
        new_status: str,
        last_error: str | None = None,
    ) -> None:
        """Transition a plan to a new status and update in-memory state.

        Args:
            plan_public_id: Plan to transition.
            new_status: Target status.
            last_error: Optional error message (for failed transitions).
        """
        now = datetime.now(UTC)
        try:
            await self.repository.update_execution_plan_status(
                public_id=plan_public_id,
                new_status=new_status,
                bus_time=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_transitions"),
                last_error=last_error,
                started_at=now if new_status == ExecutionPlanStatusEnum.ACTIVE else None,
                completed_at=now if new_status in _TERMINAL_STATUSES else None,
            )
        except Exception as exc:
            logger.error("Failed to transition plan {} to {}: {}", plan_public_id, new_status, exc)
            return
        plan = self.plans.get(plan_public_id)
        if plan is not None:
            plan_mut: dict[str, Any] = dict(plan)
            plan_mut["status"] = new_status
            if last_error is not None:
                plan_mut["last_error"] = last_error
            self.plans[plan_public_id] = cast(ExecutionPlanRow, plan_mut)
        if new_status in _TERMINAL_STATUSES:
            self._unregister_plan(plan_public_id)

    @staticmethod
    def _is_protective_plan(plan: ExecutionPlanRow | None) -> bool:
        """Return whether a plan is a tick-armed protective close plan."""
        return plan is not None and plan["plan_type"] in PROTECTIVE_PLAN_TYPES

    async def _probe_committed_protective_child(
        self, plan_public_id: str
    ) -> Literal["adopted", "missing", "unavailable"]:
        """Check whether a deterministic protective close was committed before an error."""
        if not isinstance(self.repository, SQLAlchemyRepository):
            return "missing"
        try:
            await self._complete_protective_dispatches([plan_public_id])
            return "adopted" if await self._refresh_dispatch_state(plan_public_id) else "missing"
        except Exception as exc:
            logger.warning(
                "PlanExecutorService: could not verify committed child for {}: {}",
                plan_public_id,
                exc,
            )
            return "unavailable"

    async def _defer_or_probe_dispatch(self, plan_public_id: str, now: datetime) -> bool:
        """Hold dispatch during retry backoff or while a committed child is uncertain."""
        retry_state = self._halt_retry_state.get(plan_public_id)
        if retry_state is not None and now < retry_state.next_attempt_at:
            return True
        return await self._resolve_pending_protective_child(plan_public_id, now)

    async def _resolve_pending_protective_child(self, plan_public_id: str, now: datetime) -> bool:
        """Probe an uncertain protective child before allowing any new insert.

        Returns:
            True when the caller must stop (child adopted or database still unavailable).
        """
        state = self._halt_retry_state.get(plan_public_id)
        if state is None or not state.child_may_exist:
            return False
        probe = await self._probe_committed_protective_child(plan_public_id)
        if probe == "adopted":
            await self._clear_halt_retry_state(plan_public_id, now)
            return True
        if probe == "unavailable":
            await self._record_retryable_halt_block(
                plan_public_id, state.last_code, now, child_may_exist=True
            )
            return True
        state.child_may_exist = False
        return False

    async def _handle_protective_dispatch_error(
        self,
        plan: ExecutionPlanRow,
        exc: Exception,
        now: datetime,
    ) -> bool:
        """Keep a live stop armed or adopt its child after dispatch exceptions.

        Always probes for a committed child on live protective plans so a lost
        commit answer, post-commit refresh outage, or ``<plan>:0`` unique-key
        collision adopts the stored close instead of reporting the stop ended.
        The error class only decides retry versus fail when no child is found.
        """
        plan_public_id = plan["public_id"]
        if self._is_retryable_refusal(plan, exc):
            await self._record_retryable_halt_block(
                plan_public_id, cast(CapsViolationError, exc).cap_type, now
            )
            return True
        if plan["mode"] != ExecutionModeEnum.LIVE:
            return False
        probe = await self._probe_committed_protective_child(plan_public_id)
        if probe == "adopted":
            await self._clear_halt_retry_state(plan_public_id, now)
            return True
        if probe == "unavailable" or _is_transient_dispatch_error(exc):
            await self._record_retryable_halt_block(
                plan_public_id,
                self._failure_code(exc),
                now,
                child_may_exist=probe == "unavailable",
            )
            return True
        return False

    @staticmethod
    def _is_retryable_refusal(plan: ExecutionPlanRow, exc: Exception) -> bool:
        """Return whether a refused protective close waits instead of ending its plan.

        Later evidence can clear the retryable codes. A limit can free up or be
        changed, and a live position must not lose its stop until then. A paper
        position risks nothing, so its plan still ends and nobody is alerted.

        Args:
            plan: Protective plan whose close was refused.
            exc: What the dispatch raised.

        Returns:
            True when the plan stays armed, tries again and alerts.
        """
        if not isinstance(exc, CapsViolationError):
            return False
        return exc.cap_type in EXIT_RETRYABLE_CODES or (
            plan["mode"] == ExecutionModeEnum.LIVE and exc.cap_type in _LIVE_STOP_LIMIT_CODES
        )

    @staticmethod
    def _failure_code(exc: Exception) -> str:
        """Return a short code for an alert, never an error text with database details."""
        return exc.cap_type if isinstance(exc, CapsViolationError) else type(exc).__name__

    async def _report_lost_stop(self, plan: ExecutionPlanRow, reason: str) -> None:
        """Tell the owners that a live stop ended before its close was stored.

        A plan whose end couldn't be stored stays registered and tries again, so
        it isn't lost yet.

        Args:
            plan: Plan that ended as failed.
            reason: Short code without database details.
        """
        if plan["public_id"] not in self.plans:
            await self._report_stop(plan, reason, "ended")

    async def _report_stop(self, plan: ExecutionPlanRow, reason: str, state: StopState) -> None:
        """Ask the notify service to tell the owners that a live stop didn't close.

        No order exists that could cause an alert. The send never waits, and a
        failed report never reaches the dispatch path.

        Args:
            plan: Plan whose close was refused.
            reason: Short code without database details.
            state: Whether the plan tries again or is over.
        """
        if (
            self._publisher is None
            or plan["mode"] != ExecutionModeEnum.LIVE
            or not self._is_protective_plan(plan)
        ):
            return
        try:
            page = StrategyCloseRefusedPage(
                sequence_id=self.tracker.next_sequence(STRATEGY_CLOSE_REFUSED_TOPIC),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                session_id=self.tracker.session_id,
                strategy_name=plan["plan_type"],
                wallet_public_id=plan["wallet_public_id"] or "",
                exchange=plan["exchange"],
                instrument=str(
                    plan["params"].get("native_instrument") or plan["instrument_public_id"]
                ),
                reason=reason,
                stop=state,
                plan_public_id=plan["public_id"],
            )
            await self._publisher.send_multipart(
                topic=STRATEGY_CLOSE_REFUSED_TOPIC,
                payload=page.publish_to(STRATEGY_CLOSE_REFUSED_TOPIC),
                flags=zmq.NOBLOCK,
            )
        except Exception as exc:
            logger.warning("Could not report a refused stop: {}", type(exc).__name__)

    def _build_dispatch_row(
        self,
        plan: ExecutionPlanRow,
        cmd: JsonObject,
        idx: int,
        now: datetime,
    ) -> tuple[str, TradeCommandInsertRow]:
        """Build one deterministic-idempotency TradeCommandInsertRow for a plan."""
        client_order_id = str(uuid7())
        row = TradeCommandInsertRow(
            command_type=str(cmd.get("command_type", "create")),
            shard_key=plan["shard_key"],
            exchange=plan["exchange"],
            instrument=str(cmd["instrument"]),
            mode=plan["mode"],
            strategy_id=plan["plan_type"],
            client_order_id=client_order_id,
            venue_client_id=client_order_id,
            side=str(cmd["side"]),
            order_type=str(cmd.get("order_type", "market")),
            quantity=float(cast(Any, cmd["quantity"])),
            price=cast(Any, cmd.get("price")),
            leverage=cast(Any, cmd.get("leverage")),
            reduce_only=bool(cmd.get("reduce_only", False)),
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id=plan["public_id"],
            session_id=self.tracker.session_id,
            sequence_id=self.tracker.next_sequence("plan_commands"),
            timestamp=now,
            wallet_public_id=plan["wallet_public_id"] or "",
            operator_public_id=plan["operator_public_id"],
            user_public_id=None,
            plan_public_id=plan["public_id"],
            exchange_order_id=None,
            idempotency_key=plan_command_key(plan["public_id"], idx),
            supersedes_command_id=None,
            source_surface="strategy",
        )
        return client_order_id, row

    async def _publish_halt_heartbeat(
        self,
        status: HealthStatusEnum,
        meta: JsonObject,
        now: datetime,
    ) -> None:
        """Publish protective-close health frames on the strategy heartbeat topic."""
        if self._publisher is None:
            return
        frame_count = _HALT_WARNING_BURST_FRAMES if status == HealthStatusEnum.WARNING else 1
        for _ in range(frame_count):
            self._halt_heartbeat_sequence += 1
            try:
                frame = HeartbeatData(
                    public_id=str(uuid7()),
                    timestamp=now,
                    session_id=self.tracker.session_id,
                    sequence_id=self.tracker.next_sequence(_HALT_HEARTBEAT_TOPIC),
                    component=_HALT_HEARTBEAT_COMPONENT,
                    sequence=self._halt_heartbeat_sequence,
                    status=status,
                    lag_ms=0,
                    meta=meta,
                )
                await self._publisher.send_multipart(
                    topic=_HALT_HEARTBEAT_TOPIC,
                    payload=frame.publish_to(_HALT_HEARTBEAT_TOPIC),
                )
            except Exception as exc:
                logger.warning(
                    "PlanExecutorService: failed to publish halt heartbeat: {}",
                    exc,
                )

    async def _maybe_alert_halt_blocked(
        self,
        plan_public_id: str,
        state: _HaltRetryState,
        now: datetime,
    ) -> None:
        """Alert operators when a protective close stays blocked past the grace window."""
        blocked_for = now - state.first_blocked_at
        if blocked_for < _HALT_BLOCKED_ALERT_AFTER:
            return
        if state.alerted_at is not None and now - state.alerted_at < _HALT_BLOCKED_ALERT_INTERVAL:
            return
        state.alerted_at = now
        self._halt_alert_active = True
        blocked_seconds = int(blocked_for.total_seconds())
        reason = (
            f"protective close for plan {plan_public_id} blocked for {blocked_seconds}s: "
            f"{state.last_code}"
        )
        logger.error("PlanExecutorService: {}", reason)
        await self._log_decision(
            plan_public_id=plan_public_id,
            decision_type="protective_close_blocked",
            trigger_type="tick",
            reason=reason,
            importance="action",
            evidence={
                "refusal_code": state.last_code,
                "attempts": state.attempts,
                "blocked_seconds": blocked_seconds,
            },
        )
        meta: JsonObject = {
            DEGRADED_CODE_META_KEY: DEGRADED_EXIT_UNSETTLED,
            DEGRADED_REASON_META_KEY: reason,
            "plan_public_id": plan_public_id,
            "refusal_code": state.last_code,
            "blocked_seconds": blocked_seconds,
        }
        plan = self.plans.get(plan_public_id)
        if plan is not None and state.last_code in _STOP_NOTICE_CODES:
            instrument = str(
                plan["params"].get("native_instrument") or plan["instrument_public_id"]
            )
            meta[STOP_WAITING_DEDUP_KEY_META_KEY] = waiting_stop_dedup_key(
                wallet_public_id=plan["wallet_public_id"] or "",
                exchange=plan["exchange"],
                instrument=instrument,
                plan_public_id=plan_public_id,
                reason=state.last_code,
            )
        await self._publish_halt_heartbeat(
            HealthStatusEnum.WARNING,
            meta,
            now,
        )

    async def _report_waiting_stop(self, plan_public_id: str, code: str, now: datetime) -> None:
        """Tell the owners when a limit starts to refuse a stop, and while that goes on.

        Waiting for the usual minute isn't enough: the price can cross the stop for a
        few seconds at a time, and a limit doesn't go away by itself. The time of the
        last notice survives a price that recovers. So a price that swings around the
        stop doesn't send a notice with every crossing.

        Args:
            plan_public_id: Protective plan whose close was refused.
            code: Refusal.
            now: Time of the attempt.
        """
        plan = self.plans.get(plan_public_id)
        if plan is None or code not in _STOP_NOTICE_CODES:
            return
        notices = self._stop_notices.setdefault(plan_public_id, {})
        last = notices.get(code)
        if last is None or now - last >= _STOP_NOTICE_INTERVAL:
            notices[code] = now
            await self._report_stop(plan, code, "waiting")

    async def _record_retryable_halt_block(
        self,
        plan_public_id: str,
        code: str,
        now: datetime,
        *,
        child_may_exist: bool = False,
    ) -> None:
        """Record backoff and alert when a protective plan hits a retryable refusal."""
        await self._report_waiting_stop(plan_public_id, code, now)
        existing = self._halt_retry_state.get(plan_public_id)
        if existing is None:
            state = _HaltRetryState(
                first_blocked_at=self._fired_at(plan_public_id, now),
                next_attempt_at=now + timedelta(seconds=_halt_retry_delay_seconds(1)),
                attempts=1,
                last_code=code,
                child_may_exist=child_may_exist,
            )
            self._halt_retry_state[plan_public_id] = state
        else:
            existing.attempts += 1
            existing.last_code = code
            existing.child_may_exist = existing.child_may_exist or child_may_exist
            existing.next_attempt_at = now + timedelta(
                seconds=_halt_retry_delay_seconds(existing.attempts)
            )
            state = existing
        logger.warning(
            "Protective close deferred for plan {} (attempt {}, code={}, next_retry_at={})",
            plan_public_id,
            state.attempts,
            code,
            state.next_attempt_at.isoformat(),
        )
        await self._maybe_alert_halt_blocked(plan_public_id, state, now)

    def _fired_at(self, plan_public_id: str, now: datetime) -> datetime:
        """Return when a plan's close was first committed, or ``now`` while it is armed."""
        plan = self.plans.get(plan_public_id)
        return (plan["started_at"] if plan is not None else None) or now

    def _track_unsent_exit(self, plan_public_id: str, error: str | None, now: datetime) -> None:
        """Keep counting from the fired stop after a close that was never sent is replaced.

        A replacement can meet the same obstacle and expire as well. Dropping the
        state here would restart the count with every replacement, so operators
        would never hear that the position stays open.

        Args:
            plan_public_id: Plan whose close was replaced.
            error: Durable error of the close that was not sent.
            now: Time of the replacement.
        """
        state = self._halt_retry_state.get(plan_public_id)
        self._halt_retry_state[plan_public_id] = _HaltRetryState(
            first_blocked_at=(
                self._fired_at(plan_public_id, now) if state is None else state.first_blocked_at
            ),
            next_attempt_at=now,
            attempts=0,
            last_code=error or "unsent",
            alerted_at=None if state is None else state.alerted_at,
        )

    async def _clear_accepted_exit(
        self, plan_public_id: str, order: OrderData | OrderEventData
    ) -> None:
        """Stop counting an unsent close once the venue accepts it."""
        if isinstance(order, OrderData) and order.status == OrderEventEnum.ACCEPTED:
            await self._clear_halt_retry_state(plan_public_id, datetime.now(UTC))

    async def _clear_halt_retry_state(self, plan_public_id: str, now: datetime) -> None:
        """Clear retry state for one plan and emit HEALTHY when no plans stay blocked."""
        self._halt_retry_state.pop(plan_public_id, None)
        await self._report_unblocked({"plan_public_id": plan_public_id}, now)

    async def _report_unblocked(self, meta: JsonObject, now: datetime) -> None:
        """Emit HEALTHY once after an alert when no plan stays blocked."""
        if self._halt_alert_active and not self._halt_retry_state:
            self._halt_alert_active = False
            if not self._evaluator_error_alerted_at:
                await self._publish_halt_heartbeat(HealthStatusEnum.HEALTHY, meta, now)

    async def _alert_stalled_halt_blocks(self, now: datetime) -> None:
        """Alert on clock ticks for protective plans still blocked without new ticks.

        A plan that ended takes its state with it, so the recovery is reported here.
        """
        for plan_public_id, state in tuple(self._halt_retry_state.items()):
            if plan_public_id not in self.plans:
                self._halt_retry_state.pop(plan_public_id, None)
                continue
            await self._maybe_alert_halt_blocked(plan_public_id, state, now)
        await self._report_unblocked({}, now)

    async def _record_emitted_children(
        self,
        plan: ExecutionPlanRow,
        child_ids: list[str],
        now: datetime,
    ) -> None:
        """Persist and cache newly emitted child order IDs on the plan."""
        plan_public_id = plan["public_id"]
        params_dict = plan.get("params") or {}
        existing_ids = self._extract_child_ids(params_dict)
        merged_ids = list(dict.fromkeys(existing_ids + child_ids))
        await self.repository.revise_execution_plan_params(
            public_id=plan_public_id,
            param_updates=cast(JsonObject, {"child_client_order_ids": merged_ids}),
            bus_time=now,
            session_id=self.tracker.session_id,
            sequence_id=self.tracker.next_sequence("plan_param_revisions"),
        )
        plan_mut: dict[str, Any] = dict(plan)
        params_mut: dict[str, Any] = dict(plan_mut.get("params") or {})
        params_mut["child_client_order_ids"] = merged_ids
        plan_mut["params"] = params_mut
        self.plans[plan_public_id] = cast(ExecutionPlanRow, plan_mut)

    async def _activate_protective_close(self, plan: ExecutionPlanRow, child_id: str) -> None:
        """Remember the committed close before yielding to the atomic plan write.

        If the write fails, the next breach retries only this revision. Startup
        can independently reconstruct it from the outbox idempotency key.
        """
        plan_id = plan["public_id"]
        self.plans[plan_id] = {
            **plan,
            "params": {**plan["params"], "child_client_order_ids": [child_id]},
        }
        await self._complete_protective_dispatches([plan_id])
        await self._refresh_dispatch_state(plan_id)

    async def _dispatch_commands(
        self,
        plan_public_id: str,
        commands: list[JsonObject],
    ) -> None:
        """Persist evaluator-emitted commands as TradeCommand rows.

        Protective plans emit one close. Keep them armed with exponential
        backoff on retryable refusals and never replay a committed
        close when only its activation needs retrying.

        Args:
            plan_public_id: Plan that emitted the commands.
            commands: List of command dicts from the evaluator.
        """
        now = datetime.now(UTC)
        if await self._defer_or_probe_dispatch(plan_public_id, now):
            return
        is_protective = self._is_protective_plan(self.plans.get(plan_public_id))
        plan = await self._prepare_plan_for_dispatch(plan_public_id, activate=not is_protective)
        if plan is None:
            return
        if is_protective and plan["status"] != ExecutionPlanStatusEnum.ARMED:
            return
        child_ids: list[str] = []
        try:
            for idx, cmd in enumerate(commands):
                client_order_id, row = self._build_dispatch_row(plan, cmd, idx, now)
                await self._emit_trade_command(row, plan=plan)
                self._client_order_id_index[client_order_id] = plan_public_id
                child_ids.append(client_order_id)
                if is_protective:
                    await self._activate_protective_close(plan, client_order_id)
                await self._clear_halt_retry_state(plan_public_id, now)
                await self._log_decision(
                    plan_public_id=plan_public_id,
                    decision_type="command_emitted",
                    trigger_type=str(cmd.get("trigger_type", "evaluator")),
                    reason=str(cmd.get("reason", "evaluator emitted command")),
                    importance="action",
                    evidence={"command_index": idx, "side": str(cmd["side"])},
                    emitted_command_public_id=client_order_id,
                )
        except Exception as exc:
            if (
                not child_ids
                and is_protective
                and await self._handle_protective_dispatch_error(plan, exc, now)
            ):
                return
            logger.error("Command insert failed for plan {}: {}", plan_public_id, exc)
            if not child_ids:
                await self._clear_halt_retry_state(plan_public_id, now)
                await self._transition_plan(
                    plan_public_id,
                    ExecutionPlanStatusEnum.FAILED,
                    f"Command insert failed: {exc}",
                )
                await self._report_lost_stop(plan, self._failure_code(exc))
            return
        if child_ids and not is_protective:
            await self._record_emitted_children(plan, child_ids, datetime.now(UTC))

    async def _prepare_plan_for_dispatch(
        self,
        plan_public_id: str,
        *,
        activate: bool = True,
    ) -> ExecutionPlanRow | None:
        """Validate dispatch preconditions and refresh plan state when needed."""
        plan = self.plans.get(plan_public_id)
        if plan is None:
            return None
        if await self._refresh_dispatch_state(plan_public_id):
            return None
        if not activate and (children := self._extract_child_ids(plan["params"])):
            await self._activate_protective_close(plan, children[0])
            return None
        if await self._fail_dispatch_for_invalid_route(plan_public_id, plan):
            return None
        if await self._fail_dispatch_for_missing_capabilities(plan_public_id, plan):
            return None
        if await self._cancel_dispatch_for_closed_cycle(plan_public_id, plan):
            return None
        if activate and plan["status"] == ExecutionPlanStatusEnum.ARMED:
            await self._transition_plan(plan_public_id, ExecutionPlanStatusEnum.ACTIVE)
            return self.plans.get(plan_public_id)
        return plan

    async def _refresh_dispatch_state(
        self,
        plan_public_id: str,
    ) -> bool:
        """Retire settled plans and adopt durable protective links before any new close.

        Args:
            plan_public_id: Public id of the plan about to emit commands.

        Returns:
            True when the plan is gone, settled or already has a protective child.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        current = await self.repository.get_execution_plan(plan_public_id, as_of=None)
        if current is not None and current["status"] not in TERMINAL_EXECUTION_PLAN_STATUSES:
            if self._is_protective_plan(current) and (
                children := self._extract_child_ids(current["params"])
            ):
                self.plans[plan_public_id] = current
                for child in children:
                    self._client_order_id_index[child] = plan_public_id
                return True
            return False
        logger.info(
            "PlanExecutorService: skipping dispatch for externally settled plan {} (status={})",
            plan_public_id,
            None if current is None else current["status"],
        )
        self._unregister_plan(plan_public_id)
        return True

    @staticmethod
    def _plan_leverage(plan: ExecutionPlanRow) -> int | None:
        """Return an explicit positive integer leverage from plan params, or None."""
        params = plan.get("params") or {}
        raw_leverage = params.get("leverage")
        if (
            isinstance(raw_leverage, int)
            and not isinstance(raw_leverage, bool)
            and raw_leverage > 0
        ):
            return raw_leverage
        return None

    async def _fail_dispatch_for_invalid_route(
        self,
        plan_public_id: str,
        plan: ExecutionPlanRow,
    ) -> bool:
        """Fail the plan if mode/venue, feed source, or live product support is no longer valid."""
        outcome = await self._resolve_and_verify_plan_route(plan, as_of=datetime.now(UTC))
        if isinstance(outcome, PlanRouteRefusal):
            await self._fail_unroutable_plan(plan, outcome, trigger="dispatch")
            return True
        if outcome is None:
            return False
        bound_key = self._registered_symbol_keys.get(plan_public_id)
        if bound_key is not None and bound_key != outcome.route_key:
            drift = PlanRouteRefusal(
                error_code="plan_route_drifted",
                message=(
                    f"Plan {plan_public_id} was bound to {bound_key!r} but current "
                    f"authoritative route is {outcome.route_key!r}."
                ),
                details={
                    "bound_route_key": bound_key,
                    "current_route_key": outcome.route_key,
                },
            )
            await self._fail_unroutable_plan(plan, drift, trigger="dispatch")
            return True
        return False

    async def _fail_dispatch_for_missing_capabilities(
        self,
        plan_public_id: str,
        plan: ExecutionPlanRow,
    ) -> bool:
        """Fail the plan when required capabilities are no longer available."""
        missing_caps = await self._check_capabilities(
            plan["plan_type"],
            plan["exchange"],
            plan["instrument_public_id"],
            leverage=self._plan_leverage(plan),
        )
        if not missing_caps:
            return False
        logger.error(
            "Fire-time capability check failed for plan {}: missing {}",
            plan_public_id,
            missing_caps,
        )
        await self._transition_plan(
            plan_public_id,
            ExecutionPlanStatusEnum.FAILED,
            f"Capability revoked: {missing_caps}",
        )
        await self._report_lost_stop(plan, "capability_revoked")
        return True

    async def _cancel_dispatch_for_closed_cycle(
        self,
        plan_public_id: str,
        plan: ExecutionPlanRow,
    ) -> bool:
        """Cancel the plan when its attached position cycle has already closed."""
        cycle_pid = plan.get("position_cycle_public_id")
        if not isinstance(cycle_pid, str):
            return False
        cycle_open = await self._is_cycle_open(cycle_pid)
        if cycle_open:
            return False
        logger.info(
            "Cycle {} closed before dispatch for plan {}, cancelling",
            cycle_pid,
            plan_public_id,
        )
        await self._transition_plan(
            plan_public_id,
            ExecutionPlanStatusEnum.CANCELLED,
            "cycle_closed_externally",
        )
        await self._log_decision(
            plan_public_id=plan_public_id,
            decision_type="cycle_closed_externally",
            trigger_type="dispatch",
            reason=f"Cycle {cycle_pid} closed before command dispatch",
            importance="action",
            new_status=ExecutionPlanStatusEnum.CANCELLED,
        )
        return True

    async def _log_decision(
        self,
        plan_public_id: str,
        decision_type: str,
        trigger_type: str,
        reason: str,
        importance: str,
        evidence: JsonObject | None = None,
        emitted_command_public_id: str | None = None,
        new_status: str | None = None,
    ) -> None:
        """Write a decision audit row for a plan.

        Args:
            plan_public_id: Plan this decision belongs to.
            decision_type: Type of decision (e.g. command_emitted, tick_skip).
            trigger_type: What triggered the decision (tick, execution, clock).
            reason: Human-readable explanation.
            importance: Decision importance tier (action/transition/routine).
            evidence: Optional evidence dict.
            emitted_command_public_id: Optional command id if a command was emitted.
            new_status: Optional new plan status if a transition happened.
        """
        now = datetime.now(UTC)
        decision_public_id = str(uuid7())
        decision_sequence_id = self.tracker.next_sequence("plan_decisions")
        decision_topic = plans_decisions_topic(plan_public_id)
        event = ExecutionPlanDecisionEventData(
            decision_public_id=decision_public_id,
            plan_public_id=plan_public_id,
            decision_type=decision_type,
            trigger_type=trigger_type,
            reason=reason,
            triggered_at=now,
            session_id=self.tracker.session_id,
            sequence_id=decision_sequence_id,
            public_id=str(uuid7()),
            timestamp=now,
        )
        outbox_public_id = str(uuid7())
        payload = event.publish_to(decision_topic)
        row = ExecutionPlanDecisionInsertRow(
            public_id=decision_public_id,
            plan_public_id=plan_public_id,
            decision_type=decision_type,
            decided_at=now,
            trigger_type=trigger_type,
            evidence=evidence or {},
            emitted_command_public_id=emitted_command_public_id,
            new_status=new_status,
            reason=reason,
            decision_importance=importance,
            source_surface="strategy",
        )
        outbox_event = ExecutionPlanDecisionOutboxInsertRow(
            public_id=outbox_public_id,
            decision_public_id=decision_public_id,
            plan_public_id=plan_public_id,
            topic=decision_topic,
            payload_json=payload.decode("utf-8"),
            status="pending",
            attempt_count=0,
            last_attempt_at=None,
            next_attempt_at=None,
            sent_at=None,
            error_reason=None,
            created_at=now,
        )
        try:
            persisted_decision_public_id = await self.repository.insert_execution_plan_decision(
                row=row,
                bus_time=now,
                session_id=self.tracker.session_id,
                sequence_id=decision_sequence_id,
                outbox_event=outbox_event,
            )
        except Exception as exc:
            logger.error("Failed to log decision for plan {}: {}", plan_public_id, exc)
            return
        await self._publish_decision_event(
            outbox_public_id=outbox_public_id,
            decision_public_id=persisted_decision_public_id,
            plan_public_id=plan_public_id,
            topic=decision_topic,
            payload=payload,
        )

    async def _publish_decision_event(
        self,
        *,
        outbox_public_id: str,
        decision_public_id: str,
        plan_public_id: str,
        topic: str,
        payload: bytes,
    ) -> None:
        """Publish a persisted ``plans.decisions.{plan_public_id}`` outbox row.

        DB insert plus outbox insert are the source of truth. Publish
        failure schedules the outbox row for retry and returns without
        raising so bracket / trailing-stop firing paths complete normally.

        Short-circuits when ``self._publisher is None`` (unit-test
        harness that never called ``_setup_publisher`` or environments
        where the broker XSUB endpoint isn't configured).
        """
        if self._publisher is None:
            return
        try:
            await self._publisher.send_multipart(
                topic=topic,
                payload=payload,
            )
        except Exception as exc:
            logger.warning(
                "failed to publish plans.decisions event"
                " plan_public_id={plan} decision_public_id={dec} err={err}",
                plan=plan_public_id,
                dec=decision_public_id,
                err=exc,
            )
            await self._schedule_decision_outbox_retry(
                public_id=outbox_public_id,
                decision_public_id=decision_public_id,
                plan_public_id=plan_public_id,
                current_attempt_count=0,
                error_reason=str(exc),
            )
            return
        await self._mark_decision_outbox_sent(
            public_id=outbox_public_id,
            decision_public_id=decision_public_id,
            plan_public_id=plan_public_id,
        )

    async def _check_capabilities(
        self,
        plan_type: str,
        exchange: str,
        instrument_public_id: str,
        *,
        leverage: int | None = None,
    ) -> list[str]:
        """Check if the venue supports capabilities required by a plan type.

        Args:
            plan_type: Plan type string (e.g. 'bracket').
            exchange: Exchange identifier.
            instrument_public_id: Instrument UUID.
            leverage: Margin leverage carried by the plan, or ``None`` for
                cash/unlevered orders.

        Returns:
            List of missing capability flag names (empty = all satisfied).
        """
        evaluator_cls = _EVALUATOR_REGISTRY.get(plan_type)
        if evaluator_cls is None:
            return [f"unknown_plan_type:{plan_type}"]
        required = evaluator_cls().requires_capabilities()
        if not required:
            return []
        rows = await self.repository.get_instrument_capabilities(
            as_of=None,
            exchange=exchange,
            instrument_public_id=instrument_public_id,
        )
        if not rows:
            return list(required)
        cap_row = rows[0]
        missing: list[str] = []
        for flag in required:
            if not cap_row.get(flag, False) or (
                flag == "supports_reduce_only"
                and not venue_supports_reduce_only(exchange, leverage=leverage)
            ):
                missing.append(flag)
        return missing

    async def _is_cycle_open(self, cycle_public_id: str) -> bool:
        """Check if a position cycle is still open.

        A failed lookup reaches the caller, because it is no answer. Taking it for a
        closed position would cancel a stop at the moment it fires.

        Args:
            cycle_public_id: Cycle to check.

        Returns:
            True if cycle exists and status is open, False otherwise.
        """
        cycle = await self.repository.get_position_cycle_by_public_id(cycle_public_id, as_of=None)
        return cycle is not None and cycle["status"] == "open"

    async def _sweep_cycle_closures(self) -> None:
        """Check armed plans for closed cycles.

        Targets all armed plans with a position_cycle_public_id (brackets,
        trailing stops, additional plan types). Active plans with in-flight
        child orders must go through the cancel_requested + cancel
        TradeCommand flow, handled by the cancel route, not this sweep.

        Cycle statuses are resolved in ONE batched IN-list query (HV2-M8)
        instead of a per-plan round-trip each clock tick. A cycle missing from
        the batch result is treated as not-open (matching the single-lookup
        semantics). A batch-query failure propagates to
        :meth:`_sweep_cycle_closures_safely`, which skips the tick without
        cancelling any plan — safer than the prior per-cycle path that
        cancelled a plan on a transient lookup error.
        """
        armed: list[tuple[str, str, str]] = []
        for public_id, plan in tuple(self.plans.items()):
            if plan["status"] != ExecutionPlanStatusEnum.ARMED:
                continue
            cycle_pid = plan.get("position_cycle_public_id")
            if not isinstance(cycle_pid, str):
                continue
            armed.append((public_id, str(plan["plan_type"]), cycle_pid))
        if not armed:
            return
        statuses = await self.repository.get_position_cycle_statuses_by_public_ids(
            [cycle_pid for _, _, cycle_pid in armed],
            as_of=None,
        )
        for public_id, plan_type, cycle_pid in armed:
            if statuses.get(cycle_pid) == "open":
                continue
            logger.info(
                "Clock sweep: cycle {} closed, cancelling armed {} {}",
                cycle_pid,
                plan_type,
                public_id,
            )
            await self._transition_plan(
                public_id,
                ExecutionPlanStatusEnum.CANCELLED,
                "cycle_closed_externally",
            )
            await self._log_decision(
                plan_public_id=public_id,
                decision_type="cycle_closed_externally",
                trigger_type="clock",
                reason=f"Cycle {cycle_pid} closed (detected by clock sweep)",
                importance="action",
                new_status=ExecutionPlanStatusEnum.CANCELLED,
            )

    async def _run_loop(self) -> None:
        """Run listen, checkpoint, and clock tasks until stopped."""
        tasks = [
            asyncio.create_task(self._listen_loop()),
            asyncio.create_task(self._checkpoint_loop()),
            asyncio.create_task(self._clock_loop()),
        ]
        try:
            while self._running:
                await asyncio.sleep(0.1)
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    async def _listen_loop(self) -> None:
        """Main ZMQ dispatch loop routing events to handlers.

        Per-message failures (parse errors, handler exceptions, socket
        recv errors) are caught and logged so a single bad frame can
        never silently stop the service. Only ``asyncio.CancelledError``
        (from shutdown) unwinds the loop.
        """
        if self._subscriber is None:
            logger.info("PlanExecutorService: no subscriber, listen loop inactive")
            return
        logger.info("PlanExecutorService: starting listen loop")
        try:
            while self._running:
                frame = await self._receive_message_frame()
                if frame is None:
                    continue
                topic, payload = frame
                msg = self._parse_incoming_message(topic, payload)
                if msg is None:
                    continue
                await self._dispatch_incoming_message(topic, msg)
        except asyncio.CancelledError:
            logger.info("PlanExecutorService: listen loop cancelled")
            raise

    async def _checkpoint_loop(self) -> None:
        """Persist evaluator state every ``_CHECKPOINT_INTERVAL_S`` seconds."""
        try:
            while self._running:
                await asyncio.sleep(_CHECKPOINT_INTERVAL_S)
                await self._write_checkpoints()
        except asyncio.CancelledError:
            logger.info("PlanExecutorService: checkpoint loop cancelled")
            raise

    async def _receive_message_frame(self) -> tuple[str, str] | None:
        """Receive and normalize one subscriber frame, retrying on socket failures."""
        if self._subscriber is None:
            return None
        try:
            topic_bytes, msg_bytes = await self._subscriber.recv_multipart()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("PlanExecutorService: socket recv failed: {}", exc)
            await asyncio.sleep(0.1)
            return None
        topic = topic_bytes.decode() if isinstance(topic_bytes, bytes) else str(topic_bytes)
        payload = msg_bytes.decode() if isinstance(msg_bytes, bytes) else str(msg_bytes)
        return topic, payload

    def _parse_incoming_message(
        self,
        topic: str,
        payload: str,
    ) -> ExecutionData | OrderData | OrderEventData | TickData | None:
        """Parse one inbound payload into a typed message object."""
        try:
            parsed = parse_message(payload)
        except MessageParseError as exc:
            logger.debug("PlanExecutorService: cannot parse message on {}: {}", topic, exc)
            return None
        if isinstance(parsed, (ExecutionData, OrderData, OrderEventData, TickData)):
            return parsed
        return None

    async def _dispatch_incoming_message(
        self,
        topic: str,
        msg: ExecutionData | OrderData | OrderEventData | TickData,
    ) -> None:
        """Route one parsed message to the appropriate plan handler."""
        try:
            if isinstance(msg, ExecutionData):
                await self._handle_execution(msg)
            elif isinstance(msg, (OrderData, OrderEventData)):
                await self._handle_order_status(msg)
            elif isinstance(msg, TickData):
                await self._handle_tick(topic, msg)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(
                "PlanExecutorService: handler failed for topic {}: {}",
                topic,
                exc,
            )

    async def _clock_loop(self) -> None:
        """1Hz clock dispatch to evaluators with drift compensation."""
        try:
            while self._running:
                t0 = asyncio.get_event_loop().time()
                now = datetime.now(UTC)
                await self._dispatch_clock_commands(now)
                await self._sweep_cycle_closures_safely()
                await self._alert_stalled_halt_blocks(now)
                elapsed = asyncio.get_event_loop().time() - t0
                await asyncio.sleep(max(0.0, 1.0 - elapsed))
        except asyncio.CancelledError:
            logger.info("PlanExecutorService: clock loop cancelled")
            raise

    async def _handle_execution(self, execution: ExecutionData) -> None:
        """Propagate a fill into the matching plan's state.

        Looks up the plan via ``client_order_id``. If the cumulative
        fill reaches ``total_quantity`` the plan transitions to
        ``completed``; otherwise the plan is updated to ``active`` with
        the new ``filled_quantity``.

        Args:
            execution: Incoming execution event.
        """
        await self._load_manual_plan_for_child(execution.client_order_id)
        execution_target = self._resolve_execution_target(execution)
        if execution_target is None:
            return
        plan_public_id, plan, incoming_cumulative = execution_target
        await self._clear_halt_retry_state(plan_public_id, datetime.now(UTC))
        commands = await self._run_execution_evaluator(plan_public_id, plan, execution)
        await self._dispatch_commands_safely(
            plan_public_id=plan_public_id,
            commands=commands,
            trigger="execution",
        )
        refreshed_plan = self.plans.get(plan_public_id)
        if refreshed_plan is None:
            return
        new_filled, total, is_complete, new_status = self._classify_fill_update(
            refreshed_plan,
            incoming_cumulative,
            execution.status,
        )
        now = await self._persist_fill_update(
            plan_public_id=plan_public_id,
            new_status=new_status,
            new_filled=new_filled,
            is_complete=is_complete,
        )
        if now is None:
            return
        self._apply_fill_update_locally(
            plan_public_id=plan_public_id,
            plan=refreshed_plan,
            new_filled=new_filled,
            new_status=new_status,
            is_complete=is_complete,
            completed_at=now,
        )
        logger.info(
            "PlanExecutorService: plan {} filled {}/{} → {}",
            plan_public_id,
            new_filled,
            total,
            new_status,
        )
        if is_complete:
            self._unregister_plan(plan_public_id)

    @staticmethod
    def _order_plan_transition(
        order: OrderData | OrderEventData,
    ) -> tuple[str, str | None] | None:
        """Map order terminals to plan terminals without failing rejected cancels."""
        if isinstance(order, OrderEventData):
            if order.event in (OrderEventEnum.CANCELLED, OrderEventEnum.EXPIRED):
                return order.event, None
            return None
        if order.status in (OrderEventEnum.CANCELLED, OrderEventEnum.EXPIRED):
            return order.status, None
        if order.status in (OrderEventEnum.REJECTED, "error"):
            return ExecutionPlanStatusEnum.FAILED, order.error or f"venue {order.status}"
        return None

    async def _handle_order_status(self, order: OrderData | OrderEventData) -> None:
        """Handle a non-fill order event (cancelled/rejected/expired).

        Terminal order-level statuses transition the plan accordingly.
        An acceptance ends the count of an unsent close. Other non-terminal
        statuses are ignored.

        Args:
            order: Incoming order status event.
        """
        await self._load_manual_plan_for_child(order.client_order_id)
        plan_public_id = self._client_order_id_index.get(order.client_order_id)
        if plan_public_id is None:
            return
        plan = self.plans.get(plan_public_id)
        if plan is None:
            return
        if plan["status"] in _TERMINAL_STATUSES:
            return
        transition = self._order_plan_transition(order)
        if transition is None:
            await self._clear_accepted_exit(plan_public_id, order)
            return
        new_status, last_error = transition
        if self._is_protective_plan(plan) and (
            last_error == LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
            or (
                isinstance(order, OrderData)
                and order.status == OrderEventEnum.REJECTED
                and order.reason == LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
            )
        ):
            await self._refresh_dispatch_state(plan_public_id)
            return
        if new_status in (
            ExecutionPlanStatusEnum.FAILED,
            ExecutionPlanStatusEnum.EXPIRED,
        ) and await load_protective_retry_source(self.repository, plan, order.client_order_id):
            return
        now = datetime.now(UTC)
        guarded_child = (
            order.client_order_id
            if self._is_protective_plan(plan)
            and plan["exchange"] == ExchangeEnum.KRAKEN
            and plan["mode"] == ExecutionModeEnum.LIVE
            and plan["status"]
            in (ExecutionPlanStatusEnum.ACTIVE, ExecutionPlanStatusEnum.CANCEL_REQUESTED)
            else None
        )
        try:
            transitioned = await self.repository.update_execution_plan_status(
                public_id=plan_public_id,
                new_status=new_status,
                bus_time=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_status"),
                last_error=last_error,
                completed_at=now,
                last_evaluated_at=now,
                expected_child_client_order_id=guarded_child,
            )
            if guarded_child is not None and transitioned is None:
                await self._refresh_dispatch_state(plan_public_id)
                return
        except Exception as exc:
            logger.error(
                "PlanExecutorService: failed to transition plan {} to {}: {}",
                plan_public_id,
                new_status,
                exc,
            )
            return
        logger.info(
            "PlanExecutorService: plan {} → plan status {}",
            plan_public_id,
            new_status,
        )
        self._unregister_plan(plan_public_id)

    async def _handle_tick(self, topic: str, tick: TickData) -> None:
        """Dispatch an authoritative live tick to evaluators via O(1) symbol index lookup.

        Validates live tick provenance and authoritative topic structure via
        :func:`live_tick_route_key` before consulting ``_runtime_symbol_index``,
        preventing paper replay frames (``market.paper.<source>.<symbol>.ticks``)
        and non-live venues from triggering or mutating live/paper protective plans.

        Args:
            topic: ZMQ topic the tick arrived on.
            tick: Incoming tick data.
        """
        key = live_tick_route_key(topic, tick)
        if key is None:
            return
        plan_ids = self._runtime_symbol_index.get(key)
        if not plan_ids:
            return
        now = datetime.now(UTC)
        for public_id in tuple(plan_ids):
            plan = self.plans.get(public_id)
            if not self._is_tick_dispatchable(plan):
                continue
            active_plan = cast(ExecutionPlanRow, plan)
            commands = await self._run_tick_evaluator(public_id, active_plan, tick)
            if commands is None:
                continue
            if (
                not commands
                and (retry_state := self._halt_retry_state.get(public_id)) is not None
                and not retry_state.child_may_exist
                and self.plans.get(public_id, active_plan)["status"]
                == ExecutionPlanStatusEnum.ARMED
            ):
                await self._clear_halt_retry_state(public_id, now)
            await self._dispatch_commands_safely(
                plan_public_id=public_id,
                commands=commands,
                trigger="tick",
            )
            self._last_tick_timestamps[public_id] = now

    def _resolve_execution_target(
        self,
        execution: ExecutionData,
    ) -> tuple[str, ExecutionPlanRow, float] | None:
        """Return the active plan targeted by a cumulative execution update."""
        plan_public_id = self._client_order_id_index.get(execution.client_order_id)
        if plan_public_id is None:
            return None
        plan = self.plans.get(plan_public_id)
        if plan is None:
            return None
        if plan["status"] in _TERMINAL_STATUSES:
            return None
        incoming_cumulative = float(execution.size)
        existing_filled = float(plan.get("filled_quantity", 0.0))
        if incoming_cumulative <= existing_filled + 1e-12:
            return None
        return plan_public_id, plan, incoming_cumulative

    async def _run_execution_evaluator(
        self,
        plan_public_id: str,
        plan: ExecutionPlanRow,
        execution: ExecutionData,
    ) -> list[JsonObject]:
        """Run the plan evaluator for an execution event and swallow handler errors."""
        evaluator = self.evaluators.get(plan_public_id)
        if evaluator is None:
            return []
        try:
            return await evaluator.on_execution(plan, execution)
        except Exception as exc:
            logger.error("on_execution failed for plan {}: {}", plan_public_id, exc)
            return []

    async def _dispatch_commands_safely(
        self,
        *,
        plan_public_id: str,
        commands: list[JsonObject],
        trigger: str,
    ) -> None:
        """Dispatch evaluator-emitted commands without aborting caller flow.

        An error before the close of a live stop was stored leaves its plan armed. It
        counts as a refusal: the next try waits a little and operators hear after a
        minute. A paper stop tries again too, but it risks nothing and nobody is alerted.
        """
        if not commands:
            return
        try:
            async with self._get_plan_lock(plan_public_id):
                await self._dispatch_commands(plan_public_id, commands)
        except Exception as exc:
            logger.error("dispatch failed for plan {} on {}: {}", plan_public_id, trigger, exc)
            plan = self.plans.get(plan_public_id)
            if (
                plan is not None
                and self._is_protective_plan(plan)
                and plan["mode"] == ExecutionModeEnum.LIVE
                and plan["status"] == ExecutionPlanStatusEnum.ARMED
                and not self._extract_child_ids(plan["params"])
            ):
                await self._record_retryable_halt_block(
                    plan_public_id, type(exc).__name__, datetime.now(UTC)
                )

    @staticmethod
    def _classify_fill_update(
        plan: ExecutionPlanRow,
        incoming_cumulative: float,
        execution_status: str,
    ) -> tuple[float, float, bool, str]:
        """Classify the next plan status implied by a cumulative fill update."""
        new_filled = incoming_cumulative
        total = float(plan["total_quantity"])
        qty_complete = new_filled + 1e-9 >= total
        venue_filled = execution_status == FillStatusEnum.FILLED
        is_complete = qty_complete or venue_filled
        new_status = (
            ExecutionPlanStatusEnum.COMPLETED if is_complete else ExecutionPlanStatusEnum.ACTIVE
        )
        return new_filled, total, is_complete, new_status

    async def _persist_fill_update(
        self,
        *,
        plan_public_id: str,
        new_status: str,
        new_filled: float,
        is_complete: bool,
    ) -> datetime | None:
        """Persist the fill-driven status transition and return the applied timestamp."""
        now = datetime.now(UTC)
        try:
            await self.repository.update_execution_plan_status(
                public_id=plan_public_id,
                new_status=new_status,
                bus_time=now,
                session_id=self.tracker.session_id,
                sequence_id=self.tracker.next_sequence("plan_fills"),
                filled_quantity=new_filled,
                completed_at=now if is_complete else None,
                last_evaluated_at=now,
            )
        except Exception as exc:
            logger.error(
                "PlanExecutorService: failed to update plan {} on fill: {}",
                plan_public_id,
                exc,
            )
            return None
        return now

    def _apply_fill_update_locally(
        self,
        *,
        plan_public_id: str,
        plan: ExecutionPlanRow,
        new_filled: float,
        new_status: str,
        is_complete: bool,
        completed_at: datetime,
    ) -> None:
        """Mirror a persisted fill transition into the in-memory plan cache."""
        plan_mut: dict[str, Any] = dict(plan)
        plan_mut["filled_quantity"] = new_filled
        plan_mut["status"] = new_status
        if is_complete:
            plan_mut["completed_at"] = completed_at
        self.plans[plan_public_id] = cast(ExecutionPlanRow, plan_mut)

    @staticmethod
    def _is_tick_dispatchable(plan: ExecutionPlanRow | None) -> bool:
        """Return whether a plan should receive on_tick evaluation."""
        if plan is None:
            return False
        if plan["status"] in _TERMINAL_STATUSES:
            return False
        return plan["status"] != ExecutionPlanStatusEnum.PAUSED

    async def _record_evaluator_error(
        self,
        public_id: str,
        plan: ExecutionPlanRow,
        handler: str,
        exc: Exception,
    ) -> None:
        """Log evaluator errors and emit a degraded alert after repeated failures."""
        logger.error("{} failed for plan {}: {}", handler, public_id, exc)
        if not self._is_protective_plan(plan) or plan["mode"] != ExecutionModeEnum.LIVE:
            return
        key = (public_id, handler)
        count = self._evaluator_error_counts.get(key, 0) + 1
        self._evaluator_error_counts[key] = count
        if count < _EVALUATOR_ERROR_ALERT_THRESHOLD:
            return
        now = datetime.now(UTC)
        last_alerted = self._evaluator_error_alerted_at.get(key)
        if last_alerted is not None and now - last_alerted < _EVALUATOR_ERROR_ALERT_INTERVAL:
            return
        self._evaluator_error_alerted_at[key] = now
        reason = (
            f"protective plan {public_id} {handler} failed {count} consecutive times: "
            f"{type(exc).__name__}"
        )
        await self._publish_halt_heartbeat(
            HealthStatusEnum.WARNING,
            {
                DEGRADED_CODE_META_KEY: DEGRADED_EXIT_UNSETTLED,
                DEGRADED_REASON_META_KEY: reason,
                "plan_public_id": public_id,
                "handler": handler,
                "consecutive_errors": count,
                "error_type": type(exc).__name__,
            },
            now,
        )

    async def _clear_evaluator_errors(self, public_id: str, handler: str, now: datetime) -> None:
        """Reset one handler's error state and emit HEALTHY when all alerts clear."""
        key = (public_id, handler)
        self._evaluator_error_counts.pop(key, None)
        was_alerted = self._evaluator_error_alerted_at.pop(key, None) is not None
        if was_alerted and not self._evaluator_error_alerted_at and not self._halt_alert_active:
            await self._publish_halt_heartbeat(
                HealthStatusEnum.HEALTHY,
                {"plan_public_id": public_id, "handler": handler},
                now,
            )

    async def _run_tick_evaluator(
        self,
        public_id: str,
        plan: ExecutionPlanRow,
        tick: TickData,
    ) -> list[JsonObject] | None:
        """Run the plan evaluator for a tick, alerting on repeated live stop failures."""
        evaluator = self.evaluators.get(public_id)
        if evaluator is None:
            return None
        try:
            commands = await evaluator.on_tick(plan, tick)
        except Exception as exc:
            await self._record_evaluator_error(public_id, plan, "on_tick", exc)
            return None
        await self._clear_evaluator_errors(public_id, "on_tick", datetime.now(UTC))
        return commands

    async def _dispatch_clock_commands(self, now: datetime) -> None:
        """Run on_clock across runnable plans and dispatch emitted commands."""
        for public_id, plan in tuple(self.plans.items()):
            if not self._is_tick_dispatchable(plan):
                continue
            if self._is_protective_plan(plan) and plan["status"] == ExecutionPlanStatusEnum.ACTIVE:
                await self._retry_fired_protection_safely(public_id, now)
            elif (
                self._is_protective_plan(plan)
                and plan["status"] == ExecutionPlanStatusEnum.ARMED
                and (retry_state := self._halt_retry_state.get(public_id)) is not None
                and retry_state.child_may_exist
                and now >= retry_state.next_attempt_at
            ):
                async with self._get_plan_lock(public_id):
                    await self._resolve_pending_protective_child(public_id, now)
            commands = await self._run_clock_evaluator(public_id, plan, now)
            if commands is None:
                continue
            await self._dispatch_commands_safely(
                plan_public_id=public_id,
                commands=commands,
                trigger="clock",
            )

    async def _retry_fired_protection_safely(self, public_id: str, now: datetime) -> None:
        """Keep scanning other plans if this fired exit cannot yet be replaced."""
        try:
            async with self._get_plan_lock(public_id):
                await self._retry_fired_protection(public_id, now)
        except Exception as exc:
            logger.error("Protective child lookup failed for plan {}: {}", public_id, exc)

    async def _retry_fired_protection(self, public_id: str, now: datetime) -> None:
        """Replace a refused protective child using its original fired terms.

        Every error after the refused child was found leaves a fired stop without a
        working order. So it counts as a refusal, with a wait before the next try and
        an alert after a minute. If the new order was stored before the error, the plan
        takes it over at once, because its fill may come during that wait. A failed look
        for the refused child doesn't count, because its order may be working.
        """
        plan = self.plans.get(public_id)
        state = self._halt_retry_state.get(public_id)
        if plan is None or (state is not None and now < state.next_attempt_at):
            return
        children = self._extract_child_ids(plan["params"])
        if len(children) != 1:
            return
        previous = await load_protective_retry_source(self.repository, plan, children[0])
        if previous is None:
            return
        try:
            if (
                await self._fail_dispatch_for_invalid_route(public_id, plan)
                or await self._fail_dispatch_for_missing_capabilities(public_id, plan)
                or await self._cancel_dispatch_for_closed_cycle(public_id, plan)
            ):
                return
            current = await self._emit_protective_replacement(plan, previous, now)
        except CapsViolationError as exc:
            await self._record_retryable_halt_block(public_id, exc.cap_type, now)
            return
        except Exception as exc:
            logger.error("Protective child replacement failed for plan {}: {}", public_id, exc)
            await self._record_retryable_halt_block(public_id, type(exc).__name__, now)
            current = None
        if current is None:
            await self._refresh_dispatch_state(public_id)
            return
        self.plans[public_id] = current
        self._client_order_id_index.pop(children[0], None)
        for child in self._extract_child_ids(current["params"]):
            self._client_order_id_index[child] = public_id
        self._track_unsent_exit(public_id, previous["last_error"], now)

    async def _emit_protective_replacement(
        self, plan: ExecutionPlanRow, previous: TradeCommandRow, now: datetime
    ) -> ExecutionPlanRow | None:
        """Give the preserved close a fresh frame, retaining durable provenance."""
        repository = self.repository
        if not isinstance(
            repository, SQLAlchemyRepository
        ) or not await release_refused_protective_reservation(repository, plan, previous):
            return None
        material: JsonObject = {
            "command_type": previous["command_type"],
            "instrument": previous["instrument"],
            "side": previous["side"],
            "order_type": previous["order_type"],
            "quantity": previous["quantity"],
            "price": previous["price"],
            "leverage": previous["leverage"],
            "reduce_only": previous["reduce_only"],
        }
        _, row = self._build_dispatch_row(plan, material, 0, now)
        row["idempotency_key"] = f"{plan['public_id']}:retry:{previous['public_id']}"
        row["supersedes_command_id"] = previous["public_id"]
        return await self._emit_trade_command(row, plan=plan, previous=previous)

    async def _run_clock_evaluator(
        self,
        public_id: str,
        plan: ExecutionPlanRow,
        now: datetime,
    ) -> list[JsonObject] | None:
        """Run the plan evaluator for a clock tick, alerting on repeated live stop failures."""
        evaluator = self.evaluators.get(public_id)
        if evaluator is None:
            return None
        try:
            commands = await evaluator.on_clock(plan, now)
        except Exception as exc:
            await self._record_evaluator_error(public_id, plan, "on_clock", exc)
            return None
        await self._clear_evaluator_errors(public_id, "on_clock", now)
        return commands

    async def _sweep_cycle_closures_safely(self) -> None:
        """Run cycle-closure sweep without aborting the clock loop on failure."""
        try:
            await self._sweep_cycle_closures()
        except Exception as exc:
            logger.error("Cycle closure sweep failed: {}", exc)

    async def _write_checkpoints(self) -> None:
        """Persist evaluator state for active plans whose state or watermark changed."""
        now = datetime.now(UTC)
        for public_id, evaluator in tuple(self.evaluators.items()):
            plan = self.plans.get(public_id)
            if plan is None:
                continue
            state = evaluator.build_checkpoint_state(plan)
            watermark = self._watermarks.get(public_id, 0)
            if self._last_checkpoint_signatures.get(public_id) == (state, watermark):
                continue
            try:
                await self.repository.insert_execution_plan_checkpoint(
                    plan_public_id=public_id,
                    state=state,
                    last_venue_event_id=watermark,
                    checkpoint_at=now,
                    session_id=self.tracker.session_id,
                    sequence_id=self.tracker.next_sequence("plan_checkpoints"),
                    bus_time=now,
                    last_tick_timestamp=self._last_tick_timestamps.get(public_id),
                )
            except Exception as exc:
                logger.error("Failed to checkpoint plan {}: {}", public_id, exc)
                continue
            if public_id in self.plans:
                self._last_checkpoint_signatures[public_id] = (copy.deepcopy(state), watermark)

    def get_evaluator(self, plan_type: str) -> PlanEvaluator | None:
        """Instantiate an evaluator for the given plan type.

        Args:
            plan_type: Plan type string.

        Returns:
            New evaluator instance, or None if type not registered.
        """
        cls = _EVALUATOR_REGISTRY.get(plan_type)
        if cls is None:
            return None
        return cls()

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Return default parameters for the plan executor.

        Args:
            settings: Application settings instance.

        Returns:
            Empty dict (no configurable parameters yet).
        """
        return {}

    def get_status(self) -> dict[str, Any]:
        """Return current plan executor status.

        Returns:
            Dict with active_plans count, plan_types list, and running flag.
        """
        return {
            "active_plans": len(self.plans),
            "plan_types": list({p["plan_type"] for p in self.plans.values()}),
            "running": self._running,
        }
