"""Trader coordinator module.

This module provides the central trading coordination through TraderCoordinator.
It is the single point of entry for all trading signals in the system - there
should be exactly ONE TraderCoordinator running per deployment.

The coordinator:
- Subscribes to ZMQ signal topics from strategy publishers
- Creates and manages TradingEngineService instances per instrument
- Handles settings updates and symbol mapping changes
- Monitors signal health and execution fills
"""

import asyncio
import json
import math
import time
from collections import OrderedDict
from collections import defaultdict
from collections.abc import Callable
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from functools import cached_property
from typing import Any
from typing import Literal
from typing import cast
from typing import get_args
from uuid import uuid7

import zmq
import zmq.asyncio
from loguru import logger
from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import SQLAlchemyError

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.coordinator_lifecycle import CoordinatorLifetime
from snapper.application.engine.coordinator_lifecycle import cancel_and_join
from snapper.application.engine.coordinator_lifecycle import join_cleanup
from snapper.application.engine.coordinator_lifecycle import retain_failure
from snapper.application.engine.coordinator_lifecycle import supervise_workers
from snapper.application.engine.gap_coverage import replay_covers_executions
from snapper.application.engine.guard_scanner import PairedExecutionGuardScanner
from snapper.application.engine.rollover_certification import project_legacy_spot_rollovers
from snapper.application.engine.service import InstrumentSpec
from snapper.application.engine.service import InstrumentSpecMissingError
from snapper.application.engine.service import StrategySignalOrderOptions
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.service import prepare_configured_strategy_order
from snapper.application.notify.recovery_refusal_paging import RECOVERY_REFUSAL_TOPIC
from snapper.application.notify.recovery_refusal_paging import RecoveryRefusal
from snapper.application.notify.recovery_refusal_paging import RecoveryRefusalPage
from snapper.application.notify.rules.strategy_close_refused import CLOSE_NOT_SENT
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.oneshot_roundtrip.workflow import refuse_oneshot_signal
from snapper.application.portfolio.cash_fill_log import UNKNOWN_CASH_FILL_LOG
from snapper.application.portfolio.cash_fill_log import CashFillLog
from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.application.portfolio.fill_booking import FLAT_POSITION_TOLERANCE
from snapper.application.portfolio.fill_booking import FUTURES_PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import UNKNOWN_FILL_TIME_PAYLOAD
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import FillWindow
from snapper.application.portfolio.fill_booking import SpotPoolFinancing
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.fill_booking import cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import fill_scalars_are_usable
from snapper.application.portfolio.fill_booking import fill_window
from snapper.application.portfolio.fill_booking import linear_contract_size
from snapper.application.portfolio.fill_booking import optional_cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import spot_pool_before_fill
from snapper.application.portfolio.models import PositionStateModel
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.process_parameters import TraderParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.process_manager.strategy_admission import resolve_live_signal_policy
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.services.settings import SettingsService
from snapper.application.trade.cancel_target import CancelTargetIdentityReader
from snapper.application.trade.cancel_target import CancelTargetUnresolvedError
from snapper.application.trade.cancel_target import cancel_target_exchange_order_id
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.command_request import parse_shard_key
from snapper.application.trade.fill_aliases import aliases_cover_same_fills
from snapper.application.trade.fill_aliases import fill_aliases
from snapper.application.trade.fill_aliases import require_agreeing_cash_fill_times
from snapper.application.trade.fill_aliases import resolve_live_fill_event
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.order_resolution import (
    SWEEP_SECONDS as ORDER_RESOLUTION_SWEEP_SECONDS,
)
from snapper.application.trade.order_resolution import GuardScope
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.reconciler import DEFAULT_AWAITING_TARGET_STALE_THRESHOLD_S
from snapper.application.trade.reconciler import ReconciliationLoop
from snapper.application.trade.terminal_evidence import highest_terminal
from snapper.application.trade.terminal_evidence import scoped_order_events
from snapper.application.trade.trade_service import FillProjection
from snapper.application.trade.trade_service import PositionProjection
from snapper.application.trade.trade_service import ShardState
from snapper.application.trade.trade_service import TradeService
from snapper.config.settings import AppSettings
from snapper.config.settings import get_bootstrap_settings
from snapper.config.settings import get_settings
from snapper.config.settings import get_settings_service
from snapper.config.settings import get_settings_with_service
from snapper.core.candle_price import candle_mark
from snapper.core.live_wallet_risk import RecoveryOrderTerms
from snapper.core.live_wallet_risk import is_wallet_proved_cash_spot_sell
from snapper.core.numeric import covers_fill_quantity
from snapper.core.numeric import is_positive_finite
from snapper.core.paired_execution import paired_halt_reason
from snapper.core.partitioning import ShardOwnership
from snapper.core.partitioning import ShardOwnershipError
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.strategy_order_cap import parse_positive_decimal
from snapper.core.types import ORDER_STATUS_REASON_ADOPTED
from snapper.core.types import TERMINAL_FILL_TIMEOUT_SECONDS
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionMode
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import HealthStatus
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderCommandEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderExchange
from snapper.core.types import PairedExecutionGroupStatusEnum
from snapper.core.types import PairedExecutionLegStatusEnum
from snapper.core.types import PairedFillProjection
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.core.wallet_short import compute_legacy_wallet_short
from snapper.core.wallet_short import compute_wallet_short
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.database_outage import database_outage_boundary
from snapper.data.order_locks import canonical_wallet
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import RefusedFillEvidence
from snapper.data.order_resolution_store import guard_row_for_order
from snapper.data.paper_source_venue import new_paper_source
from snapper.data.repository import OrderIdentityScope
from snapper.data.repository import PairedLegOrderScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository_types import AccrualLedgerInsertRow
from snapper.data.repository_types import AccrualLedgerRow
from snapper.data.repository_types import BookedFillInsertRow
from snapper.data.repository_types import CheckpointUpsertRow
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import InstrumentSpecRow
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import PairedExecutionGroupInsertRow
from snapper.data.repository_types import PairedExecutionGroupRow
from snapper.data.repository_types import PairedExecutionLegInsertRow
from snapper.data.repository_types import PairedExecutionLegRow
from snapper.data.repository_types import PositionCycleInsertRow
from snapper.data.repository_types import PositionCycleRow
from snapper.data.repository_types import PositionProjectionUpsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import TradeProjectionCheckpointRow
from snapper.data.repository_types import VenueEventRow
from snapper.infrastructure.symbols.functions import is_tradeable
from snapper.infrastructure.symbols.functions import resolve_symbol_public_id
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.messaging.infrastructure.gap_detector import GapDetector
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import HWM_ORDER_FLOW
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import FundingAccrualData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.schemas.data import SignalData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message
from snapper.messaging.topics.builders import ParsedOrderTopic
from snapper.messaging.topics.builders import ParsedSignalTopic
from snapper.messaging.topics.builders import accrual_topic
from snapper.messaging.topics.builders import order_command_topic
from snapper.messaging.topics.builders import order_event_topic
from snapper.messaging.topics.builders import parse_order_event_topic
from snapper.messaging.topics.builders import parse_signal_topic

_bootstrap_settings = get_bootstrap_settings()

_VENUE_RECOVERY_HOLD_SECONDS = 10.0
"""How long one executor session must keep reporting recovery before a release.

Executors send a heartbeat every second by default. Buffered old frames arrive
in a burst, so they cannot span this time.
"""

_VENUE_RECOVERY_MAX_GAP_SECONDS = 3.0
"""Longest silence between two claims before the wait starts again.

Without it, one claim before a stall and one buffered behind it would look
like a long recovery.
"""

_VENUE_RECOVERY_MAX_AGE = timedelta(seconds=30)
"""Largest difference between a recovery report's timestamp and this clock.

Clocks further apart keep the halt in force.
"""

_RECOVERY_MAX_ATTEMPTS = 3
_REARM_RETIRED_CIDS_MAX = 10_000
"""Bound of the retired-cid LRU guarding late adopted re-arm frames (#155).

Mirrors the engine exec-id dedupe bound; at one order per second this
covers hours of lookback while capping memory."""

_COMPLETED_GROUP_REPLAY_WINDOW = timedelta(days=7)
"""How far back startup recovery replays fills into COMPLETED paired groups.

A late original fill that landed while the coordinator was DOWN must reopen
its completed group (the live reopen trigger never fires for events already
persisted), but listing ALL completed groups is unbounded over a deployment's
lifetime, so the replay is bounded to groups completed within this window.
Venue late fills realistically trail by minutes; a week is a generous margin
for an extended outage. A fill older than the window is reconciliation /
operator territory.
"""


def _compute_pending_boundaries(
    frequency_hours: int,
    position_opened_at: datetime,
    last_accrued_at: datetime | None,
    now: datetime,
) -> list[datetime]:
    """Compute accrual boundary timestamps that are due but not yet applied.

    Boundaries are absolute UTC times aligned to ``frequency_hours``
    epochs (e.g., every 4 hours from midnight: 00:00, 04:00, 08:00,
    ...). The list is clamped so that the earliest boundary is after
    ``position_opened_at`` (a reopened position must not retro-charge
    boundaries from a previous open cycle) and after
    ``last_accrued_at`` (boundaries already persisted are not
    replayed).

    Args:
        frequency_hours: Hours between accrual boundaries.
        position_opened_at: Timestamp when the current position was
            opened. Boundaries before this time are excluded.
        last_accrued_at: Most recent accrued boundary (from the
            ledger), or None if no accrual has ever been applied.
        now: Current UTC time. Boundaries strictly before ``now`` are
            included; the boundary AT ``now`` is excluded (it will be
            applied on the next iteration).

    Returns:
        Sorted list of boundary datetimes to be applied.
    """
    interval = timedelta(hours=frequency_hours)
    interval_seconds = interval.total_seconds()
    start_after = max(
        position_opened_at,
        last_accrued_at if last_accrued_at is not None else position_opened_at,
    )
    epoch = datetime(2020, 1, 1, tzinfo=UTC)
    start_elapsed = (start_after - epoch).total_seconds()
    first_n = int(start_elapsed // interval_seconds) + 1
    boundaries: list[datetime] = []
    n = first_n
    while len(boundaries) <= 100:
        boundary = epoch + timedelta(seconds=n * interval_seconds)
        if boundary >= now:
            break
        boundaries.append(boundary)
        n += 1
    return boundaries


_ACCRUAL_POLL_SECONDS: float = 60.0

_RECOVERY_REFUSAL_REPEAT_SECONDS: float = 60.0
"""Pause between two notices that orders are refused until a restart."""

_FUNDING_TYPE_TO_ACCRUAL_TYPE: dict[str, Literal["funding", "rollover", "borrow"]] = {
    "spot_margin_rollover": "rollover",
    "perpetual_funding": "funding",
}


def _projection_calc_version(exchange: str) -> int:
    """Return the checkpoint fold version for an execution venue."""
    if exchange == ExchangeEnum.KRAKEN_FUTURES:
        return FUTURES_PROJECTION_CALC_VERSION
    return PROJECTION_CALC_VERSION


def _funding_charge(
    exchange: str, spec: InstrumentSpecRow, position: PositionProjection, rate: float
) -> tuple[float, float] | None:
    """Calculate quote notional and signed funding using explicit contract terms."""
    mark_price = position.entry_price or 0.0
    short_perpetual = spec["funding_type"] == "perpetual_funding" and position.position_qty < 0
    if exchange != ExchangeEnum.KRAKEN_FUTURES:
        notional = abs(position.position_qty) * mark_price
        return notional, notional * (-rate if short_perpetual else rate)
    multiplier = linear_contract_size(
        spec["quantity_unit"], spec.get("contract_payoff_model"), spec["contract_size"]
    )
    if multiplier is None:
        return None
    contract_notional = (
        abs(Decimal(str(position.position_qty))) * multiplier * Decimal(str(mark_price))
    )
    charge = contract_notional * Decimal(str(rate))
    return float(contract_notional), float(-charge if short_perpetual else charge)


@dataclass(frozen=True)
class _RetiredOrderRoute:
    """Short-lived ownership evidence for a fill or a stronger terminal."""

    expires_at: float
    shard: str
    wallet: str
    reported: float


@dataclass(frozen=True)
class SignalRoutingContext:
    """Parsed routing data for one signal delivery."""

    exchange: OrderExchange
    mode: str
    strategy_tag: str | None
    wallet_public_id: str
    operator_public_id: str
    engine_key: str
    shard_key: str


_UNFILLED_END_STATUSES: frozenset[str] = frozenset(
    {
        TradeCommandStatusEnum.REJECTED,
        TradeCommandStatusEnum.CANCELLED,
        TradeCommandStatusEnum.EXPIRED,
        TradeCommandStatusEnum.FAILED,
    }
)
"""Command statuses that end an order the venue never accepted."""

_NO_REFUSED_CLOSE: frozenset[str] = frozenset({"target-reached", "order-in-flight"})
"""Sizing outcomes that leave no position behind without another report."""

_ORDER_COMMAND_TYPES: frozenset[str] = frozenset({"create", "submit"})
"""Command types that send an order."""

_SUBMIT_EVENTS: frozenset[str] = frozenset(
    {"order_accepted", "order_rejected", "order_submit_unknown", "order_terminal"}
)
"""Venue events that show what a submit led to, the newest one last."""


@dataclass(frozen=True)
class CheckpointRecoveryContext:
    """Resolved identity needed to recover one checkpoint-backed shard."""

    shard_key: str
    exchange: str
    instrument: str
    mode: str
    strategy_tag: str | None
    wallet_public_id: str
    now: datetime | None = None


@dataclass(frozen=True)
class CheckpointGapContext:
    """Inputs needed to validate or correct one checkpoint fill gap."""

    shard_key: str
    wallet_public_id: str
    exchange: str
    mode: str
    now: datetime
    checkpoint: TradeProjectionCheckpointRow | None


@dataclass(frozen=True)
class GapRecoveryContext:
    """Durable inputs needed to rebuild one venue-event gap."""

    shard_key: str
    exchange: str
    instrument: str
    mode: str
    strategy_tag: str | None
    events: list[VenueEventRow]
    effective_wallet: str


@dataclass(frozen=True)
class ActiveOrderRecoveryContext:
    """Normalized identity fields from one active order row."""

    instrument: str
    exchange: str
    wallet_public_id: str
    mode: str


def _booked_fill_from_event(event: VenueEventRow, shard_key: str) -> BookedFillInsertRow | None:
    """Build the dedupe row a recovered fill would have been booked under."""
    size = event["fill_size"]
    client_order_id = event["client_order_id"]
    exec_key = event["exec_id"] or event["trade_id"]
    if size is None or not client_order_id or not exec_key:
        return None
    return {
        "wallet_public_id": event.get("wallet_public_id") or "",
        "exchange": event["exchange"],
        "client_order_id": client_order_id,
        "exec_key": exec_key,
        "quantity": size,
        "shard_key": shard_key,
        "booked_at": datetime.now(UTC),
    }


def _same_execution(
    row: BookedFillInsertRow, other: BookedFillInsertRow, aliases: set[str]
) -> bool:
    """Match an execution alias only within the same scoped order."""
    return (
        canonical_wallet(row["wallet_public_id"]) == canonical_wallet(other["wallet_public_id"])
        and row["exchange"] == other["exchange"]
        and row["client_order_id"] == other["client_order_id"]
        and other["exec_key"] in aliases
    )


async def _sweep_order_resolution(guard: OrderResolutionGuard) -> None:
    """Offer every open guard to proof and alert on its age, forever."""
    while True:
        await asyncio.sleep(ORDER_RESOLUTION_SWEEP_SECONDS)
        try:
            await guard.sweep()
        except Exception:
            logger.exception("ZMQTrader: order resolution sweep failed; retrying next cycle")


class _EngineRegistry(dict[str, "TradingEngineService"]):
    """``self.engines`` subclass that auto-indexes engines on insert.

    Wrapping the engines map ensures every ``self.engines[key] = engine``
    site — including the direct insertions test helpers reach for —
    fans out into the fill-dispatch lookup indices the
    :py:class:`TraderCoordinator` maintains for O(1) coid/scope match.
    The auto-register callback is owned by the coordinator so it sees
    the full ``self``-bound state when the engine arrives.
    """

    def __init__(
        self,
        register_callback: Callable[[TradingEngineService], None],
    ) -> None:
        """Bind the auto-registration callback the trader uses to keep indices fresh."""
        super().__init__()
        self._on_register = register_callback

    def __setitem__(self, key: str, value: TradingEngineService) -> None:
        """Insert and fan out the new engine to the trader's lookup indices."""
        super().__setitem__(key, value)
        self._on_register(value)


@register_process(
    "trader_coordinator",
    description="Trading coordinator",
    priority=40,
    role=ProcessRoleEnum.CORE,
    tags=("trading", "signals", "risk"),
    parameters_model=TraderParameters,
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class TraderCoordinator(RegisterableProcess):
    """Central trading coordinator - ONE instance per system.

    The TraderCoordinator is the heart of the trading system. It:
    - Subscribes to strategy signal topics via ZMQ
    - Dynamically creates TradingEngineService for each instrument/exchange
    - Routes signals to appropriate engines
    - Handles system events (settings changes, symbol mapping updates)
    - Monitors execution fills and order status updates

    Only ONE TraderCoordinator should run per deployment to ensure
    consistent position tracking and risk management.

    Attributes:
        settings: Application settings.
        signal_topics: List of ZMQ topics to subscribe for signals.
        repository: Database repository for instrument persistence.
        engines: Dict mapping engine_key to TradingEngineService instances.
        zmq_context: ZMQ context for signal subscription.
        signal_subscriber: ZMQ subscriber socket.
        last_signal_time: Dict tracking last signal time per engine.
        execution_publisher: ZMQ publisher for order requests.
    """

    def __init__(
        self,
        signal_topics: list[str] | None = None,
        *,
        settings: AppSettings | None = None,
    ):
        """Initialize the trader coordinator.

        Args:
            signal_topics: List of ZMQ topic prefixes to subscribe to.
                Defaults to ["signals."] to receive all strategy signals.
            settings: Optional pre-built :class:`AppSettings` for tests
                that need to inject per-coordinator
                ``coordinator_instance_id`` / ``coordinator_instance_count``
                without going through the DB-backed settings service.
                When ``None`` (production), :meth:`_initialize_settings`
                upgrades ``self.settings`` via
                :func:`get_settings_with_service` exactly as before.
        """
        self._lifetime = CoordinatorLifetime()
        self.settings = get_settings()
        self._injected_settings: AppSettings | None = settings
        self.signal_topics = signal_topics or ["signals."]
        self.repository = get_repository(self.settings.db_url)
        self._engines_by_pending_coid: dict[str, TradingEngineService] = {}
        self._engines_by_scope: dict[tuple[str, str, str], TradingEngineService] = {}
        self._engines_by_scope_legacy: dict[tuple[str, str], TradingEngineService] = {}
        self.engines: _EngineRegistry = _EngineRegistry(self._register_engine_for_lookup)
        self.zmq_context: zmq.asyncio.Context | None = None
        self.signal_subscriber: ValidatedSubscriber | None = None
        self.last_signal_time: dict[str, float] = {}
        self.execution_context: zmq.Context[Any] | None = None
        self.execution_publisher: ValidatedPublisher | None = None
        self.msg_publisher: MessagePublisher | None = None
        self._tracker: SequenceTracker = SequenceTracker()
        self._gap_detector: GapDetector = GapDetector("trader")
        self._current_topic: str = ""
        self.trade_service: TradeService = TradeService()
        self.outbox: OutboxDispatcher | None = None
        self.guard_scanner: PairedExecutionGuardScanner | None = None
        self._order_shard_keys: dict[str, str] = {}
        self._order_shard_wallets: dict[str, str] = {}
        self._poisoned_client_order_ids: set[str] = set()
        self._scope_shard_keys: dict[tuple[str, str, str], set[tuple[str, str]]] = {}
        self._legacy_scope_shard_keys: dict[tuple[str, str], set[tuple[str, str]]] = {}
        self._consumed_venue_event_watermarks: dict[str, int] = {}
        self._recovered_venue_event_watermarks: dict[str, int] = {}
        self._projection_identities: dict[str, tuple[str, str, str]] = {}
        self._projection_locks: dict[tuple[str, str, str], asyncio.Lock] = {}
        self._trusted_recovery_shards: set[str] = set()
        self._recovery_baseline_shards: set[str] = set()
        self._diverged_live_fill_shards: set[str] = set()
        self._failed_recovery_shard_prefixes: set[tuple[str, str, str, str]] = set()
        self._failed_recovery_identities: set[tuple[str, str, str]] = set()
        self._recovery_certification_failed = False
        self._unowned_fill_scopes: set[tuple[str, str]] = set()
        self._checkpoint_recovered_shard_keys: set[str] = set()
        self._checkpoint_recovered_shard_wallets: dict[str, str] = {}
        self._rearm_retired_cids: OrderedDict[str, _RetiredOrderRoute | None] = OrderedDict()
        self._wallet_short_to_id: dict[str, str] = {}
        self._unhealthy_executor_scopes: set[str] = set()
        self._venue_recovery_claims: dict[str, tuple[str, float, float]] = {}
        self._ownership: ShardOwnership | None = None
        self._caps_enforcer: TradingCapsEnforcer | None = None
        self.order_resolution: OrderResolutionGuard | None = None
        self._unbooked_fills: dict[str, list[BookedFillInsertRow]] = {}
        self._active_live_orders: list[OrderRow] = []

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Get default parameters from settings.

        Args:
            settings: Application settings instance.

        Returns:
            Dict with default parameters for TraderCoordinator.
        """
        return {
            "signal_topics": ["signals."],
        }

    def __repr__(self) -> str:
        """Return string representation."""
        return f"TraderCoordinator(signal_topics={self.signal_topics})"

    @staticmethod
    def _build_engine_key(
        instrument: str,
        exchange: str,
        mode_or_tag: str,
        wallet_public_id: str,
    ) -> str:
        """Build the in-memory engine_key string.

        Wallet-aware sharding: when ``wallet_public_id`` is
        non-empty, the key gets a ``-w{wallet_short}`` suffix where
        ``wallet_short`` is the last 12 hex characters of the wallet
        UUID7 with dashes stripped (matching the spawner naming used
        by ``ProcessLauncherService.spawn_per_wallet_executors`` and
        the ``TradingEngineService._shard_key`` segment). Empty
        ``wallet_public_id`` keeps the flat format
        (``{instrument}@{exchange}-{mode_or_tag}``) for backwards
        compatibility with the single-wallet template path.

        The wallet-aware key is what unblocks the
        ``_on_signal`` fail-closed guard:
        the recovery sites at :meth:`_recover_from_checkpoints`,
        :meth:`_recover_from_executions`, and
        :meth:`_recover_active_orders` all parse the persisted
        ``shard_key`` segment back into ``wallet_public_id`` so
        live and recovery engines key the same way.
        """
        base = f"{instrument}@{exchange}-{mode_or_tag}"
        if wallet_public_id:
            wallet_short = compute_wallet_short(wallet_public_id)
            return f"{base}-w{wallet_short}"
        return base

    @staticmethod
    def _parse_shard_key(shard_key: str) -> tuple[str, str, str, str, str | None] | None:
        """Parse a persisted ``shard_key`` into its components.

        Thin delegate to the shared
        :func:`snapper.application.trade.command_request.parse_shard_key`
        (the executor-side request reconstruction needs the identical
        parse), kept as a method for the existing call sites and tests.

        Returns:
            Tuple of ``(exchange, instrument, mode, wallet_short,
            strategy_tag)`` where ``wallet_short`` is empty for
            legacy keys and ``strategy_tag`` is None when absent.
            Returns ``None`` if the key has fewer than 3 segments.
        """
        return parse_shard_key(shard_key)

    async def start(self) -> None:
        """Own setup, recovery, supervised workers and final resource cleanup.

        Recovery remains ordered before intake. Each constructed coordinator
        supports one start; external stop joins this lifetime before resources
        are released, including when setup or recovery fails.
        """
        await self._lifetime.run(self._start_trading, self._cleanup_owned_resources)

    async def _start_trading(self) -> None:
        """Initialize settings and recover state before starting signal intake."""
        logger.info("Starting ZMQ Signal TraderCoordinator")
        logger.info(f"Signal Topics: {self.signal_topics}")
        await self._initialize_settings()
        self._ownership = self._build_ownership()
        logger.info(
            "TraderCoordinator instance {}/{} owns ~{:.1f}% of shards",
            self._ownership.instance_id,
            self._ownership.instance_count,
            100.0 / self._ownership.instance_count,
        )
        self._caps_enforcer = self._build_caps_enforcer()
        self._setup_external_execution()
        self._setup_trading_components()
        self._setup_signal_subscriber()
        self._setup_trade_services()
        self.order_resolution = self._build_order_resolution()
        with database_outage_boundary():
            await self._recover_engine_state_with_retry()
        await self._recover_paired_execution_leg_fills()
        await self._recover_paired_execution_guard_state()
        await self._run_trading_loop()

    def _build_ownership(self) -> ShardOwnership:
        """Construct :class:`ShardOwnership` from current ``self.settings``.

        Called from :meth:`start` after ``_initialize_settings`` has
        upgraded (or test-injected) ``self.settings``. Validation is
        fail-fast: ``instance_count < 1``, ``instance_id`` outside
        ``[0, instance_count)``, or ``instance_count > 1`` on a SQLite
        backend raises :class:`ValueError` with a message naming the
        invalid value, which surfaces the operator misconfiguration
        before any signal is dispatched. SQLite compiles
        ``SELECT ... FOR UPDATE`` (and ``NOWAIT``) to a plain SELECT, so
        multiple coordinators cannot serialize their row claims — the
        money-path CAS/claim DALs would race instead of queueing, which
        only PostgreSQL prevents. A single-instance SQLite coordinator is
        allowed but logged: concurrent WRITER processes against the same
        file (e.g. a full local ZMQ stack) carry the same caveat, per the
        repository module's documented locking contract.

        Returns:
            A validated :class:`ShardOwnership` for this coordinator.

        Raises:
            ValueError: If ``coordinator_instance_count < 1``,
                ``coordinator_instance_id`` is outside the half-open
                range ``[0, instance_count)``, or ``instance_count > 1``
                with a SQLite repository backend.
        """
        instance_id = self.settings.coordinator_instance_id
        instance_count = self.settings.coordinator_instance_count
        if instance_count < 1:
            raise ValueError(f"coordinator_instance_count must be >= 1, got {instance_count}")
        if not 0 <= instance_id < instance_count:
            raise ValueError(
                f"coordinator_instance_id {instance_id} out of range [0, {instance_count})"
            )
        if self.repository.dialect_name == "sqlite":
            if instance_count > 1:
                raise ValueError(
                    "coordinator_instance_count > 1 is unsupported on a SQLite "
                    "backend: SELECT ... FOR UPDATE is a no-op on sqlite, so "
                    "cross-instance row claims cannot serialize; use PostgreSQL "
                    "for multi-instance deployments"
                )
            logger.warning(
                "ZMQTrader: SQLite backend — SELECT ... FOR UPDATE is a no-op; "
                "running additional writer processes against this database file "
                "is unsupported (see the repository module locking contract)"
            )
        return ShardOwnership(
            instance_id=instance_id,
            instance_count=instance_count,
        )

    def _build_caps_enforcer(self) -> TradingCapsEnforcer | None:
        """Construct the process-singleton :class:`TradingCapsEnforcer`.

        Wires ``USDConverter(repository)`` as the pricing oracle and
        hands both to the enforcer. Called once at
        :meth:`start` after settings resolve + ownership is built so
        the enforcer is ready before any child engine is spawned.
        Returns ``None`` when the repository is not a
        :class:`SQLAlchemyRepository` — test fixtures that inject a
        MagicMock repo fall through the enforcer entirely, which is
        the same behavior the engine had before so pre-existing
        coordinator tests stay byte-identical.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        pricing = USDConverter(repository=self.repository)
        return TradingCapsEnforcer(repository=self.repository, pricing=pricing)

    async def _initialize_settings(self) -> None:
        """Upgrade settings to DB-backed instance for runtime access.

        Without this, accessing DB settings like risk_r_per_trade would
        raise RuntimeError because the bootstrap-only AppSettings does
        not have a SettingsService.
        When ``__init__`` received a
        pre-built :class:`AppSettings` via the ``settings`` kwarg, the
        DB-service upgrade is skipped and the injected instance becomes
        ``self.settings``. This lets integration tests provide
        per-coordinator ``coordinator_instance_id`` without spinning up
        a DB-backed settings service per instance.
        """
        if self._injected_settings is not None:
            self.settings = self._injected_settings
            self.repository = get_repository(self.settings.db_url)
            await self._build_wallet_short_cache()
            logger.info("ZMQTrader: using injected settings (test path)")
            return

        settings_service = await get_settings_service(
            self.settings.db_url,
            self.settings.zmq_broker_xsub,
        )
        self.settings = get_settings_with_service(settings_service)
        self.repository = get_repository(self.settings.db_url)
        await self._build_wallet_short_cache()
        logger.info("ZMQTrader: Settings service initialized with database access")

    async def _build_wallet_short_cache(self) -> None:
        """Populate the wallet_short -> wallet_public_id cache.

        Reads every active row from ``wallet_credentials`` and indexes
        the wallet by its 12-hex-char prefix. The cache lets the
        signal-routing path resolve a wallet UUID7 from a parsed
        ``shard_key`` segment without an extra DB roundtrip per
        message. Boot-time only — rotation requires a coordinator
        restart, matching the executor credential pull contract.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        try:
            credentials = await self.repository.list_active_wallet_credentials(
                as_of=datetime.now(UTC)
            )
        except Exception as exc:
            logger.warning(f"ZMQTrader: failed to load wallet_credentials cache: {exc}")
            return
        cache: dict[str, str] = {}
        for row in credentials:
            wallet_public_id = row["wallet_public_id"]
            new_short = compute_wallet_short(wallet_public_id)
            self._install_canonical_short(cache, new_short, wallet_public_id)
        for row in credentials:
            wallet_public_id = row["wallet_public_id"]
            new_short = compute_wallet_short(wallet_public_id)
            legacy_short = compute_legacy_wallet_short(wallet_public_id)
            if legacy_short == new_short:
                continue
            self._install_legacy_alias(cache, legacy_short, wallet_public_id)
        self._wallet_short_to_id = cache
        logger.info(f"ZMQTrader: wallet_short cache populated with {len(cache)} entries")

    @staticmethod
    def _install_canonical_short(
        cache: dict[str, str],
        wallet_short: str,
        wallet_public_id: str,
    ) -> None:
        """Insert a canonical (last-12) ``wallet_short → wallet_public_id`` entry.

        Two different wallets sharing the canonical short means a real
        collision in the random portion of their UUID7s — birthday-bound
        to ~1 in 2^48 per same-exchange wallet pair. Log error and skip
        the second insertion so signal routing for the first wallet
        keeps working; the operator regenerates the second wallet.
        """
        existing = cache.get(wallet_short)
        if existing and existing != wallet_public_id:
            logger.error(
                f"ZMQTrader: canonical wallet_short collision on '{wallet_short}' "
                f"between {existing} and {wallet_public_id}; signal routing "
                f"to the second wallet will fail"
            )
            return
        cache[wallet_short] = wallet_public_id

    @staticmethod
    def _install_legacy_alias(
        cache: dict[str, str],
        legacy_short: str,
        wallet_public_id: str,
    ) -> None:
        """Install a legacy (first-12) alias only when the slot is empty.

        The legacy alias keeps recovery from old persisted ``shard_key``
        strings working after the algorithm change from first-12 to
        last-12. The canonical pass MUST run first so canonical keys
        own their slots; this pass refuses to overwrite a canonical
        owner — that would silently re-route live signals away from
        the legitimate wallet to one whose timestamp prefix happened
        to match. When the legacy alias would shadow another wallet's
        canonical key, log a warning so the operator notices that
        old persisted shard_keys for ``wallet_public_id`` will now
        recover to the canonical owner instead.
        """
        existing = cache.get(legacy_short)
        if existing is None:
            cache[legacy_short] = wallet_public_id
            return
        if existing == wallet_public_id:
            return
        logger.warning(
            f"ZMQTrader: legacy wallet_short alias '{legacy_short}' for "
            f"{wallet_public_id} collides with canonical owner {existing}; "
            f"persisted shard_keys with first-12={legacy_short} will resolve "
            f"to {existing} — verify recovery for {wallet_public_id} if it "
            f"has older shard_keys in DB"
        )

    async def _recover_engine_state(self) -> None:
        """Rebuild engine confirmed state from checkpoints, executions, and active orders.

        Step 0: Park unidentified live fills before replay. Restore TradeService from checkpoints,
            replay delta VenueEvents, create engines with restored state;
            correct any fill dropped under the scalar watermark by overlaying
            a chronological venue-event replay (R9).
        Step 1: Full-replay for shards without checkpoints (legacy path).
        Step 1b: Venue-plane gap recovery (R9) — rebuild non-checkpoint,
            non-funding shards whose recorded fills exceed consumed fills,
            including venue-only shards the execution-replay pass never visits.
        Step 2: Query active orders across ALL exchanges, create engines
            for orders that have no executions yet, set order_in_flight.
        Step 3: Reconcile position_cycles against recovered engine state
            so non-flat shards always have an active cycle row and the
            ShardState cycle cache is populated before live fills arrive.
        Step 4: Restore open guards before publishing position projections so a
            restart cannot certify a scope with an unidentified live fill.
        """
        now = datetime.now(UTC)
        if self.order_resolution is not None and isinstance(self.repository, SQLAlchemyRepository):
            conflicts = await self.order_resolution.restore_unbookable_fills(
                self.repository, self._venue_gap_shard_is_local
            )
            for shard_key, wallet_public_id, anchor in conflicts:
                await self._record_recovery_shard_failure(
                    shard_key,
                    durable_wallet_public_id=wallet_public_id or None,
                    anchor=anchor,
                )
        recovered_shards = await self._recover_from_checkpoints(now)
        await self._recover_from_executions(now, recovered_shards)
        await self._recover_venue_event_gaps(now)
        await self._recover_active_orders(now)
        await self._reconcile_position_cycles()
        await self._rebuild_order_resolution()
        await self._rebuild_position_projections()
        self._recovered_venue_event_watermarks = self._consumed_venue_event_watermarks.copy()
        logger.info(
            f"ZMQTrader: Engine recovery complete: "
            f"{len(self.engines)} engines, "
            f"{sum(1 for e in self.engines.values() if e.order_in_flight)} in-flight"
        )

    async def _recover_engine_state_with_retry(self) -> None:
        """Run a clean recovery pass, retrying transient database outages.

        Each failed transient pass is discarded in full before the readiness
        gate runs. Three complete passes bound startup while allowing two
        recoveries from a database restart. The readiness gate supplies the
        one-second bounded backoff and its own 120-second outage budget.
        Exhaustion remains a distinct uncertified outcome and raises out of
        startup so the process supervisor owns escalation.

        Raises:
            DatabaseUnavailableError: If all recovery attempts encounter
                transient database failures.
        """
        last_transient: OSError | DBAPIError | None = None
        for attempt in range(1, _RECOVERY_MAX_ATTEMPTS + 1):
            try:
                await self._recover_engine_state()
                return
            except (OSError, DBAPIError) as exc:
                if not self.repository._is_transient_db_connection_error(exc):
                    raise
                last_transient = exc
                self._discard_partial_recovery_state()
                await self.repository.wait_until_ready()
                logger.warning(
                    "ZMQTrader: transient database failure discarded recovery "
                    "pass {}/{}; database ready for a clean retry",
                    attempt,
                    _RECOVERY_MAX_ATTEMPTS,
                )
        self._recovery_certification_failed = True
        raise DatabaseUnavailableError(
            f"engine recovery exhausted {_RECOVERY_MAX_ATTEMPTS} transient attempts"
        ) from last_transient

    def _discard_partial_recovery_state(self) -> None:
        """Replace every in-memory projection and index built by recovery.

        Recovery also performs durable checkpoint, cycle, and position
        projection upserts. Those repository operations are idempotent; this
        reset removes the non-durable partial pass so the next pass derives its
        result only from the durable database snapshot it reads.
        """
        self.trade_service = TradeService()
        self._engines_by_pending_coid.clear()
        self._engines_by_scope.clear()
        self._engines_by_scope_legacy.clear()
        self.engines = _EngineRegistry(self._register_engine_for_lookup)
        self._order_shard_keys.clear()
        self._order_shard_wallets.clear()
        self._rearm_retired_cids.clear()
        self._poisoned_client_order_ids.clear()
        self._scope_shard_keys.clear()
        self._legacy_scope_shard_keys.clear()
        self._consumed_venue_event_watermarks.clear()
        self._recovered_venue_event_watermarks.clear()
        self._projection_identities.clear()
        self._projection_locks.clear()
        self._trusted_recovery_shards.clear()
        self._recovery_baseline_shards.clear()
        self._diverged_live_fill_shards.clear()
        self._failed_recovery_shard_prefixes.clear()
        self._failed_recovery_identities.clear()
        self._checkpoint_recovered_shard_keys.clear()
        self._checkpoint_recovered_shard_wallets.clear()
        self._unbooked_fills.clear()
        self._active_live_orders = []
        if self.order_resolution is not None:
            self.order_resolution.reset()
        self._recovery_certification_failed = False

    async def _recover_paired_execution_leg_fills(self) -> None:
        """Re-project paired-execution leg fills from authoritative venue_events on startup.

        The live fill projection runs only on the live fill path, so a grouped
        leg whose order filled while the coordinator was DOWN would recover with
        ``filled_signed_qty == 0`` and stay invisible to the guard scanner's halt
        projection and the startup halt-mirror recovery. This pass re-reads the
        AUTHORITATIVE durable ``venue_events``
        (the executor writes them fail-closed with the cumulative ``cum_fill_size``
        BEFORE publishing) and re-projects each owned active leg's MAX cumulative
        ORIGINAL fill via the monotonic projection DAL — a leg already projected
        live is a no-op; a downtime fill is restored. When the guard is enabled it
        ALSO re-derives each leg's ``compensated_signed_qty`` from its reduce-only
        flatten orders (mirroring the live compensation projection), so a flatten
        that filled during downtime is restored too. Covers ``armed`` / ``broken`` /
        ``compensating`` / ``manual_intervention`` groups — a leg can be in any of
        these while a sibling's flatten is mid-flight — plus groups COMPLETED
        within :data:`_COMPLETED_GROUP_REPLAY_WINDOW`: a late
        original fill that landed during the downtime re-projects through the
        fill DAL, whose completed-group path reopens the group to
        ``compensating`` so the scanner re-halts and re-flattens the residual.
        Runs AFTER ``_recover_engine_state``
        and BEFORE the trading loop, so the post-recovery guard scanner sees the
        restored exposure. Gated on a SQL repository + shard ownership; per-leg
        fail-soft so one bad leg (e.g. the data-integrity duplicate-client_order_id
        guard) never blocks startup.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        if self._ownership is None:
            return
        now = datetime.now(UTC)
        try:
            groups = await self.repository.list_current_paired_execution_groups(
                [
                    PairedExecutionGroupStatusEnum.ARMED.value,
                    PairedExecutionGroupStatusEnum.BROKEN.value,
                    PairedExecutionGroupStatusEnum.COMPENSATING.value,
                    PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
                ]
            )
            groups = list(
                groups
            ) + await self.repository.list_recent_completed_paired_execution_groups(
                now - _COMPLETED_GROUP_REPLAY_WINDOW
            )
        except Exception as exc:
            logger.error(
                f"ZMQTrader: paired-execution leg fill recovery group list failed, skipping: {exc}"
            )
            return
        for group in groups:
            try:
                await self._reproject_group_leg_fills(self.repository, self._ownership, group, now)
            except Exception as exc:
                logger.error(
                    f"ZMQTrader: paired-execution leg fill recovery for group "
                    f"{group['public_id']} failed, continuing: {exc}"
                )

    async def _reproject_group_leg_fills(
        self,
        repository: SQLAlchemyRepository,
        ownership: ShardOwnership,
        group: PairedExecutionGroupRow,
        now: datetime,
    ) -> None:
        """Re-project the max cumulative fill of each owned dispatched leg of one group.

        Reads the group's CURRENT active legs (clock-skew-safe, pairing with the
        current-active group list) and re-projects each owned leg bound to a
        client order. A per-leg failure (e.g. the data-integrity
        duplicate-client_order_id guard) is logged at HIGH severity and skipped so
        one bad leg never blocks the rest; the leg-read failure for THIS group is
        caught by the caller so one bad group never blocks the others.
        """
        legs = await repository.get_current_paired_execution_legs(group["public_id"])
        for leg in legs:
            if not ownership.owns(leg["shard_key"]):
                continue
            client_order_id = leg["client_order_id"]
            if client_order_id is None:
                continue
            try:
                await self._reproject_leg_fill(repository, leg, client_order_id, now)
            except Exception as exc:
                logger.error(
                    f"ZMQTrader: paired-execution leg fill recovery failed for leg "
                    f"{leg['public_id']} (client_order_id {client_order_id}), continuing: {exc}"
                )

    async def _reproject_leg_fill(
        self,
        repository: SQLAlchemyRepository,
        leg: PairedExecutionLegRow,
        client_order_id: str,
        now: datetime,
    ) -> None:
        """Project one owned leg's max cumulative venue fill, if any, onto the leg.

        Re-derives the ORIGINAL fill (``filled_signed_qty``) from the leg's
        ``client_order_id`` and then, when the guard is enabled, re-derives the
        COMPENSATION fill (``compensated_signed_qty``) from the leg's reduce-only
        flatten orders (recovery parity with the live compensation projection)
        so a flatten that filled while the coordinator was down is restored.
        Both projections read the
        authoritative ``venue_events`` and are idempotent no-ops when the live
        path already applied them.
        """
        leg_scope = PairedLegOrderScope(
            client_order_id=client_order_id,
            wallet_public_id=leg["wallet_public_id"],
            exchange=leg["exchange"],
            mode=str(leg.get("mode") or ExecutionModeEnum.LIVE),
            instrument=leg["instrument"],
        )
        reviewed_ids = (
            self.order_resolution.reviewed_fill_ids_for(
                leg["wallet_public_id"], leg["exchange"], client_order_id, leg["instrument"]
            )
            if self.order_resolution is not None and leg["wallet_public_id"]
            else frozenset()
        )
        event = (
            await repository.get_max_cumulative_fill_venue_event(
                leg_scope, exclude_public_ids=reviewed_ids
            )
            if reviewed_ids
            else await repository.get_max_cumulative_fill_venue_event(leg_scope)
        )
        if event is not None:
            raw_cum = event.get("cum_fill_size")
            if not optional_cumulative_fill_size_is_usable(raw_cum):
                self._handle_unusable_paired_leg_witness(client_order_id, event)
                return
            cum_fill_size = float(raw_cum) if raw_cum is not None else 0.0
            signed_qty = cum_fill_size if leg["side"] == TradeSideEnum.BUY else -cum_fill_size
            new_status = (
                PairedExecutionLegStatusEnum.FILLED.value
                if event["status"] == FillStatusEnum.FILLED.value
                else PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value
            )
            await repository.project_paired_execution_leg_fill(
                leg_scope,
                signed_qty,
                new_status,
                now,
                self._tracker.session_id,
                self._tracker.next_sequence(f"paired.fill.recover.{client_order_id}"),
                exchange_order_id=event["exchange_order_id"],
                last_venue_event_id=event["id"],
            )
        if _bootstrap_settings.paired_execution_guard_enabled:
            try:
                await repository.reproject_paired_execution_leg_compensation(
                    leg["public_id"],
                    now,
                    self._tracker.session_id,
                    self._tracker.next_sequence(f"paired.comp.recover.{leg['public_id']}"),
                )
            except UnusableFillAmountError as exc:
                logger.error(
                    "ZMQTrader: refusing paired-leg compensation recovery for {}: {}",
                    leg["public_id"],
                    exc,
                )
                self._recovery_certification_failed = True

    def _handle_unusable_paired_leg_witness(
        self, client_order_id: str, event: VenueEventRow
    ) -> None:
        """Fail certification when an unreviewed unusable paired-leg witness appears."""
        logger.error(
            "ZMQTrader: refusing paired-leg recovery for {}: unusable cum_fill_size={!r}",
            client_order_id,
            event.get("cum_fill_size"),
        )
        self._recovery_certification_failed = True

    async def _recover_paired_execution_guard_state(self) -> None:
        """Rebuild paired-execution guard in-memory state from the DB on startup.

        Runs AFTER :meth:`_recover_engine_state` and BEFORE the signal listener
        starts (in :meth:`_run_trading_loop`), so a NEW grouped signal is never
        accepted before the in-memory shard-halt mirror is restored. Both effects
        are read-only on the DB (the guard scanner re-projects any missing durable
        halt within one cycle):

        - Halt mirror (halt-driven): for every CURRENT active durable halt,
          re-halt this coordinator's owned leg shards in ``trade_service``. The
          durable halt is the authoritative record, so a halt closed by
          ``clear_paired_execution_halt`` is excluded — a deliberately-cleared
          pair is never re-halted on restart (a group-driven restore from
          still-``broken`` groups would wrongly re-wedge it).
        - Outbox wake: if any active ``armed`` group has an owned leg, wake the
          outbox once so its held commands re-dispatch immediately rather than
          waiting for the first poll.

        Gated on a SQL repository + shard ownership (skipped in tests). The halt
        mirror and the outbox wake are INDEPENDENT best-effort steps (each wrapped
        in its own fail-closed handler, mirroring ``_recover_engine_state``), so a
        DB error restoring the safety-critical halt mirror never suppresses the
        outbox wake, and neither ever blocks startup.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        if self._ownership is None:
            return
        try:
            await self._restore_paired_execution_halt_mirror(self.repository, self._ownership)
        except Exception as exc:
            logger.warning(
                f"ZMQTrader: paired-execution halt mirror recovery failed, continuing: {exc}"
            )
        try:
            await self._wake_outbox_for_owned_armed_groups(self.repository, self._ownership)
        except Exception as exc:
            logger.warning(
                f"ZMQTrader: paired-execution outbox wake recovery failed, continuing: {exc}"
            )

    async def _restore_paired_execution_halt_mirror(
        self,
        repository: SQLAlchemyRepository,
        ownership: ShardOwnership,
    ) -> None:
        """Re-halt this coordinator's owned leg shards from every active halt.

        Reads CURRENT active legs (``get_current_paired_execution_legs``), not a
        temporal ``as_of`` view, so a leg stamped with a slightly future
        ``timestamp`` under clock skew is still mirrored — a temporal read would
        skip it and leave the owned shard un-halted until the scanner's next
        cycle, reopening the very startup window this recovery closes.

        Each halt is mirrored INDEPENDENTLY: a per-halt leg-read error logs and
        skips only that halt, so one transient failure never drops the mirror for
        the OTHER halted pairs. The scanner re-projects any skipped halt within a
        cycle.

        The mirror reason is the canonical per-scope :func:`paired_halt_reason`
        key (NOT the durable row's human-readable reason): the scanner's halt
        mirror and the quiet-halt sweep's reason-scoped release use the same
        key, so a halt restored here is released the moment its scope quiets —
        a mismatched string would strand the mirror until the next restart.
        """
        halts = await repository.list_active_paired_execution_halts()
        for halt in halts:
            try:
                legs = await repository.get_current_paired_execution_legs(halt["group_public_id"])
            except Exception as exc:
                logger.warning(
                    f"ZMQTrader: paired-execution halt {halt['public_id']} leg restore failed, "
                    f"skipping: {exc}"
                )
                continue
            mirror_reason = paired_halt_reason(
                halt["wallet_public_id"], halt["strategy_id"], halt["group_key"]
            )
            for leg in legs:
                if ownership.owns(leg["shard_key"]):
                    self.trade_service.halt_shard(leg["shard_key"], mirror_reason)

    async def _wake_outbox_for_owned_armed_groups(
        self,
        repository: SQLAlchemyRepository,
        ownership: ShardOwnership,
    ) -> None:
        """Wake the outbox for an owned leg of a currently armed group."""
        if self.outbox is None:
            return
        armed = await repository.list_current_paired_execution_groups(
            [PairedExecutionGroupStatusEnum.ARMED.value]
        )
        for group in armed:
            legs = await repository.get_current_paired_execution_legs(group["public_id"])
            if any(ownership.owns(leg["shard_key"]) for leg in legs):
                self.outbox.notify()
                return

    async def _recover_from_checkpoints(self, now: datetime) -> set[str]:
        """Restore shards from persisted checkpoints + delta replay.

        Returns:
            Set of engine_keys that were fully recovered from checkpoints.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return set()
        try:
            checkpoints = await self.repository.get_all_checkpoints(as_of=now)
        except Exception as e:
            if isinstance(
                e, OSError | DBAPIError
            ) and self.repository._is_transient_db_connection_error(e):
                raise
            logger.error(f"ZMQTrader: Failed to query checkpoints for recovery: {e}")
            self._recovery_certification_failed = True
            return set()
        if not checkpoints:
            logger.info("ZMQTrader: No checkpoints found, using full replay")
            return set()

        recovered: set[str] = set()
        for checkpoint in checkpoints:
            try:
                engine_key = await self._recover_checkpoint_row(checkpoint, now)
            except Exception as exc:
                if isinstance(
                    exc, OSError | DBAPIError
                ) and self.repository._is_transient_db_connection_error(exc):
                    raise
                logger.exception(
                    f"ZMQTrader: checkpoint recovery failed for {checkpoint['shard_key']}"
                )
                await self._record_checkpoint_failure(
                    checkpoint["shard_key"], checkpoint.get("wallet_public_id"), checkpoint, now=now
                )
                continue
            if engine_key is not None:
                recovered.add(engine_key)
        return recovered

    async def _has_conflicting_symbol_lineage(
        self,
        engine: TradingEngineService,
        anchors: Sequence[datetime],
        *,
        checkpoint_shard: str | None = None,
    ) -> bool:
        """Reject a historical owner that differs from the selected engine's catalog identity."""
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        expected = engine.instrument_specs.get(engine.instrument, {}).get("public_id")
        try:
            resolved = set(
                await self.repository.get_recovery_symbol_owners(
                    engine.instrument, engine.exchange, anchors, checkpoint_shard
                )
            )
        except Exception:
            logger.exception(
                "ZMQTrader: cannot verify recovery symbol history on {}", engine._shard_key
            )
        else:
            if expected:
                resolved.add(expected)
            if len(resolved) <= 1:
                return False
            logger.error(
                "ZMQTrader: refusing mixed instrument identities {} on {}",
                resolved,
                engine._shard_key,
            )
        self._recovery_certification_failed = True
        self._trusted_recovery_shards.discard(engine._shard_key)
        return True

    async def _resolve_failure_instrument_public_id(
        self,
        instrument: str,
        exchange_str: str,
        anchors: Sequence[datetime],
        checkpoint_shard: str | None = None,
    ) -> str | None:
        """Resolve one unambiguous canonical instrument ID across candidate timestamps."""
        repository = cast(SQLAlchemyRepository, self.repository)
        if checkpoint_shard is not None:
            try:
                owners = await repository.get_recovery_symbol_owners(
                    instrument, exchange_str, anchors, checkpoint_shard
                )
            except Exception:
                logger.exception(
                    "ZMQTrader: checkpoint owner lookup failed on {}", checkpoint_shard
                )
                return None
            return next(iter(owners)) if len(owners) == 1 else None
        resolved: set[str] = set()
        for candidate in anchors:
            try:
                instrument_public_id = await repository.get_instrument_public_id_by_symbol(
                    native_symbol=instrument,
                    exchange=exchange_str,
                    as_of=candidate,
                )
            except Exception:
                return None
            if instrument_public_id is not None:
                resolved.add(instrument_public_id)
        return next(iter(resolved)) if len(resolved) == 1 else None

    async def _record_recovery_shard_failure(
        self,
        shard_key: str,
        *,
        durable_wallet_public_id: str | None = None,
        anchor: datetime | None = None,
        candidate_anchors: Sequence[datetime] = (),
        include_checkpoint_history: bool = False,
    ) -> None:
        """Attribute a failed recovery candidate to its aggregate group.

        A candidate that fails BEFORE identity registration leaves no
        registry component, so the projection writer cannot see the
        missing sibling. The failure is recorded CANONICALLY as the
        (instrument_public_id, mode, wallet_public_id) identity —
        rename-proof and wallet-cache-proof — with the shard-key prefix
        kept as a secondary net for same-boot spellings. When canonical
        attribution is itself unavailable (unparsable key, unresolved
        wallet, missing or contradictory instrument across anchors), the
        WHOLE certification fails instead: an unattributable failure must
        block everything.

        Args:
            shard_key: The failed recovery candidate.
            durable_wallet_public_id: The candidate's DURABLE wallet id
                (e.g. from its checkpoint row) — preferred over the
                boot-time wallet-short cache, which renames and
                collisions can poison.
            anchor: Primary temporal anchor for the instrument resolution
                (e.g. the checkpoint's own timestamp); defaults to now.
            candidate_anchors: Additional observation timestamps to check so
                a single unambiguous catalog identity survives pre-catalog
                or post-retirement sibling rows.
            include_checkpoint_history: Include observations already covered by
                the checkpoint when attributing a rejected delta.
        """
        parsed = self._parse_shard_key(shard_key)
        if parsed is None:
            self._recovery_certification_failed = True
            return
        exchange_str, instrument, mode_str, wallet_short, _tag = parsed
        prefixes = getattr(self, "_failed_recovery_shard_prefixes", None)
        if prefixes is None:
            prefixes = set()
            self._failed_recovery_shard_prefixes = prefixes
        prefixes.add((exchange_str, instrument, mode_str, wallet_short))
        wallet_public_id = durable_wallet_public_id or (
            self._wallet_short_to_id.get(wallet_short, "") if wallet_short else ""
        )
        instrument_public_id = None
        if isinstance(self.repository, SQLAlchemyRepository):
            anchors = tuple(
                dict.fromkeys((*((anchor,) if anchor is not None else ()), *candidate_anchors))
            ) or (datetime.now(UTC),)
            instrument_public_id = await self._resolve_failure_instrument_public_id(
                instrument, exchange_str, anchors, shard_key if include_checkpoint_history else None
            )
        if not wallet_public_id or instrument_public_id is None:
            logger.warning(
                f"ZMQTrader: failed recovery candidate {shard_key} cannot be "
                f"canonically attributed — failing the WHOLE projection certification"
            )
            self._recovery_certification_failed = True
            return
        identities = getattr(self, "_failed_recovery_identities", None)
        if identities is None:
            identities = set()
            self._failed_recovery_identities = identities
        identities.add((instrument_public_id, mode_str, wallet_public_id))

    @staticmethod
    def _checkpoint_fill_anchor(checkpoint: TradeProjectionCheckpointRow | None) -> datetime | None:
        """Use fill evidence even when a checkpoint's net quantity and totals are zero."""
        if checkpoint is None:
            return None
        try:
            aliases = json.loads(checkpoint.get("seen_exec_ids") or "[]")
        except json.JSONDecodeError:
            return checkpoint["checkpoint_at"]
        if (
            checkpoint.get("position_qty")
            or checkpoint.get("turnover")
            or checkpoint.get("realized_pnl")
            or checkpoint.get("entry_price") is not None
            or checkpoint.get("position_opened_at") is not None
            or aliases != []
        ):
            return checkpoint["checkpoint_at"]
        return None

    async def _record_checkpoint_failure(
        self,
        shard_key: str,
        wallet_public_id: str | None,
        checkpoint: TradeProjectionCheckpointRow | None,
        *,
        now: datetime | None = None,
        events: Sequence[VenueEventRow] = (),
    ) -> None:
        """Attribute a rejection against the restart catalog and all durable fills."""
        restart = now or datetime.now(UTC)
        await self._record_recovery_shard_failure(
            shard_key,
            durable_wallet_public_id=wallet_public_id or None,
            anchor=self._checkpoint_fill_anchor(checkpoint),
            candidate_anchors=(
                (restart, *self._event_recovery_anchors(events, restart)) if events else (restart,)
            ),
            include_checkpoint_history=True,
        )

    async def _recover_checkpoint_row(
        self,
        checkpoint: TradeProjectionCheckpointRow,
        now: datetime,
    ) -> str | None:
        """Recover one checkpoint-backed shard, or return ``None`` to full-replay it."""
        shard_key = checkpoint["shard_key"]
        if self._ownership is not None and not self._ownership.owns(shard_key):
            logger.debug(
                "ZMQTrader: skipping checkpoint for foreign shard {} (owner {}/{})",
                shard_key,
                self._ownership.instance_id,
                self._ownership.instance_count,
            )
            return None
        context = await self._checkpoint_recovery_context(checkpoint, now)
        if context is None:
            return None
        if not await self._checkpoint_version_allows_restore(context, checkpoint):
            return None
        delta_events = await self._load_checkpoint_delta_events(checkpoint, shard_key)
        if delta_events is None:
            return None
        await self._enrich_futures_multipliers(self._unreviewed_fill_events(delta_events))
        if not self._validate_checkpoint_delta(
            context, delta_events
        ) or not await self._live_checkpoint_delta_has_unique_fills(context, delta_events):
            self._checkpoint_recovered_shard_keys.add(shard_key)
            self._checkpoint_recovered_shard_wallets[shard_key] = context.wallet_public_id
            await self._record_checkpoint_failure(
                shard_key, context.wallet_public_id, checkpoint, now=now, events=delta_events
            )
            return None
        engine = await self._checkpoint_recovery_engine(context, checkpoint)
        if engine is None:
            return None
        delta_events = self._bookable_recovery_events(delta_events)
        await self._resolve_contract_fill_units(delta_events)
        await self._resolve_spot_fill_financing(delta_events)
        if not await self._restore_checkpoint_trade_service(context, checkpoint, delta_events):
            return None
        self._checkpoint_recovered_shard_keys.add(shard_key)
        if context.wallet_public_id:
            self._checkpoint_recovered_shard_wallets[shard_key] = context.wallet_public_id
        fill_state_certain = await self._correct_checkpoint_fill_gap(
            shard_key,
            context.wallet_public_id,
            context.exchange,
            context.mode,
            now,
            checkpoint,
        )
        await self._register_checkpoint_open_orders(checkpoint, shard_key, now)
        accruals_certain = await self._replay_checkpoint_accruals(
            checkpoint=checkpoint,
            now=now,
            instrument=context.instrument,
            exchange_str=context.exchange,
            mode_str=context.mode,
            wallet_public_id=context.wallet_public_id,
            shard_key=shard_key,
        )
        accruals_certain = await self._checkpoint_accruals_certain(context, accruals_certain)
        return await self._complete_checkpoint_recovery(
            context,
            checkpoint,
            engine,
            certain=fill_state_certain and accruals_certain,
        )

    async def _checkpoint_version_allows_restore(
        self,
        context: CheckpointRecoveryContext,
        checkpoint: TradeProjectionCheckpointRow,
    ) -> bool:
        """Apply the checkpoint calculation-version recovery policy."""
        version = checkpoint["projection_calc_version"]
        current_version = _projection_calc_version(context.exchange)
        genuine_integer = isinstance(version, int) and not isinstance(version, bool)
        if genuine_integer and version == current_version:
            return True
        known_older = version is None or (genuine_integer and 0 < version < current_version)
        if known_older and not await self._checkpoint_shard_has_accruals(
            context, checkpoint["checkpoint_at"]
        ):
            logger.warning(
                f"ZMQTrader: checkpoint {context.shard_key} uses projection calc "
                f"version {version!r}; replaying the authoritative ledger under "
                f"current version {current_version}"
            )
            return False
        reason = (
            "cannot be rebuilt because it carries funding accruals"
            if known_older
            else f"has unknown or future projection calc version {version!r}"
        )
        logger.warning(
            f"ZMQTrader: checkpoint {context.shard_key} {reason}; leaving the identity UNCERTIFIED"
        )
        self._checkpoint_recovered_shard_keys.add(context.shard_key)
        if context.wallet_public_id:
            self._checkpoint_recovered_shard_wallets[context.shard_key] = context.wallet_public_id
        await self._record_recovery_shard_failure(
            context.shard_key,
            durable_wallet_public_id=context.wallet_public_id or None,
            anchor=(
                checkpoint["checkpoint_at"]
                if known_older
                else self._checkpoint_fill_anchor(checkpoint)
            ),
            candidate_anchors=(context.now or datetime.now(UTC),),
            include_checkpoint_history=True,
        )
        return False

    async def _checkpoint_shard_has_accruals(
        self,
        context: CheckpointRecoveryContext,
        checkpoint_at: datetime | None,
    ) -> bool:
        """Fail closed when stale checkpoint state may include funding cash."""
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository) or checkpoint_at is None:
            return True
        try:
            instrument_public_id = await repository.get_instrument_public_id_by_symbol(
                native_symbol=context.instrument,
                exchange=context.exchange,
                as_of=checkpoint_at,
            )
            if instrument_public_id is None:
                return True
            return await repository.shard_has_any_accruals(
                context.wallet_public_id,
                instrument_public_id,
                context.mode,
                checkpoint_at,
            )
        except Exception:
            return True

    async def _checkpoint_recovery_context(
        self,
        checkpoint: TradeProjectionCheckpointRow,
        now: datetime,
    ) -> CheckpointRecoveryContext | None:
        """Resolve and validate the durable identity of one checkpoint."""
        shard_key = checkpoint["shard_key"]
        parsed_shard = self._parse_shard_key(shard_key)
        if parsed_shard is None:
            logger.warning(
                f"ZMQTrader: Invalid shard_key format for OWNED checkpoint {shard_key} "
                f"— failing the whole projection certification (an unparsable key is "
                f"an unattributable identity; recovery cannot bound its blast radius)"
            )
            self._recovery_certification_failed = True
            return None
        exchange, instrument, mode, wallet_short, strategy_tag = parsed_shard
        if exchange not in get_args(OrderExchange):
            logger.warning(f"ZMQTrader: Checkpoint exchange {exchange} not valid, skipping")
            await self._record_checkpoint_failure(
                shard_key, checkpoint.get("wallet_public_id"), checkpoint, now=now
            )
            return None
        wallet_public_id = checkpoint.get(
            "wallet_public_id"
        ) or await self._resolve_checkpoint_wallet_public_id(
            shard_key,
            wallet_short,
            checkpoint["checkpoint_at"] or now,
        )
        return CheckpointRecoveryContext(
            now=now,
            shard_key=shard_key,
            exchange=exchange,
            instrument=instrument,
            mode=mode,
            strategy_tag=strategy_tag,
            wallet_public_id=wallet_public_id,
        )

    def _validate_checkpoint_delta(
        self,
        context: CheckpointRecoveryContext,
        delta_events: list[VenueEventRow],
    ) -> bool:
        """Apply fail-closed identity and payload checks to checkpoint delta events."""
        parsed_shard = self._parse_shard_key(context.shard_key)
        wallet_short = parsed_shard[3] if parsed_shard is not None else ""
        if (
            context.wallet_public_id
            and wallet_short
            and not context.wallet_public_id.endswith(wallet_short)
        ):
            logger.warning(
                f"ZMQTrader: checkpoint {context.shard_key} embeds wallet segment "
                f"{wallet_short} that DISAGREES with its durable wallet "
                f"{context.wallet_public_id} — failing the whole projection certification"
            )
            self._recovery_certification_failed = True
        foreign_delta = [
            event
            for event in delta_events
            if event.get("wallet_public_id")
            and context.wallet_public_id
            and event["wallet_public_id"] != context.wallet_public_id
        ]
        if foreign_delta:
            logger.warning(
                f"ZMQTrader: checkpoint {context.shard_key} delta replay carries "
                f"{len(foreign_delta)} events from a DIFFERENT full wallet (suffix-twin "
                f"collision on the shard string) — failing the whole projection "
                f"certification"
            )
            self._recovery_certification_failed = True
        if not self._venue_events_match_shard(
            delta_events, context.exchange, context.instrument, context.mode
        ):
            logger.warning(
                f"ZMQTrader: checkpoint {context.shard_key} delta replay carries events whose "
                f"exchange/instrument/mode CONTRADICT the shard identity — failing "
                f"the whole projection certification"
            )
            self._recovery_certification_failed = True
        delta_fills = [
            event for event in delta_events if event.get("event_type") == "fill_observed"
        ]
        if not self._fill_events_sound(self._unreviewed_fill_events(delta_fills)):
            logger.warning(
                f"ZMQTrader: checkpoint {context.shard_key} delta replay carries malformed or "
                f"identity-conflicting fill payloads — leaving the identity UNCERTIFIED "
                f"(an attributable malformed row quarantines only its own identity, not "
                f"the whole node)"
            )
            return False
        return True

    async def _live_checkpoint_delta_has_unique_fills(
        self, context: CheckpointRecoveryContext, events: list[VenueEventRow]
    ) -> bool:
        """Check later live observations against earlier fills before restoring a delta."""
        if context.mode != ExecutionModeEnum.LIVE or self.order_resolution is None:
            return True
        try:
            for event in events:
                if event["event_type"] != "fill_observed":
                    continue
                if self.order_resolution.is_owner_reviewed(event):
                    continue
                aliases = {
                    alias for alias in (event.get("exec_id"), event.get("trade_id")) if alias
                }
                if aliases and await self._find_live_fill_witness(event, aliases) is None:
                    logger.error(
                        "ZMQTrader: ambiguous live fill aliases at checkpoint {}", context.shard_key
                    )
                    return False
        except Exception as exc:
            if isinstance(
                exc, OSError | DBAPIError
            ) and self.repository._is_transient_db_connection_error(exc):
                raise
            logger.error(
                "ZMQTrader: could not prove live alias ownership at checkpoint {}: {}",
                context.shard_key,
                exc,
            )
            return False
        return True

    async def _checkpoint_accruals_certain(
        self,
        context: CheckpointRecoveryContext,
        replay_certain: bool,
    ) -> bool:
        """Confirm that checkpoint recovery does not depend on an unknown accrual watermark."""
        repository = self.repository
        if not replay_certain or not isinstance(repository, SQLAlchemyRepository):
            return replay_certain
        if context.shard_key in self._verified_checkpoint_rollovers:
            return await self._checkpoint_rollover_ledger_unchanged(context)
        try:
            instrument_public_id = await repository.get_instrument_public_id_by_symbol(
                native_symbol=context.instrument,
                exchange=context.exchange,
                as_of=datetime.now(UTC),
            )
            if instrument_public_id is None:
                return False
            has_accruals = await repository.shard_has_any_accruals(
                context.wallet_public_id,
                instrument_public_id,
                context.mode,
                datetime.now(UTC),
            )
        except Exception:
            return False
        if not has_accruals:
            return True
        logger.warning(
            f"ZMQTrader: {context.shard_key} carries funding accruals; certification "
            f"requires the durable accrual watermark (Phase 4) — accrual "
            f"timestamps are coordinator-clock and a skewed writer could "
            f"hide one from the replay window; leaving UNCERTIFIED"
        )
        return False

    async def _checkpoint_recovery_engine(
        self,
        context: CheckpointRecoveryContext,
        checkpoint: TradeProjectionCheckpointRow,
    ) -> TradingEngineService | None:
        """Bind the entire durable fill history before restoring a checkpoint or its delta."""
        engine = await self._create_engine_for_recovery(
            context.instrument,
            context.exchange,
            strategy_tag=context.strategy_tag,
            wallet_public_id=context.wallet_public_id,
            operator_public_id=checkpoint.get("operator_public_id") or "",
        )
        if engine is None:
            await self._record_checkpoint_failure(
                context.shard_key, context.wallet_public_id, checkpoint, now=context.now
            )
            return None
        anchor = self._checkpoint_fill_anchor(checkpoint)
        anchors = (anchor,) if anchor is not None else ()
        if await self._has_conflicting_symbol_lineage(
            engine, anchors, checkpoint_shard=context.shard_key
        ):
            self._checkpoint_recovered_shard_keys.add(context.shard_key)
            self._checkpoint_recovered_shard_wallets[context.shard_key] = context.wallet_public_id
            return None
        return engine

    async def _complete_checkpoint_recovery(
        self,
        context: CheckpointRecoveryContext,
        checkpoint: TradeProjectionCheckpointRow,
        engine: TradingEngineService,
        *,
        certain: bool,
    ) -> str:
        """Restore, register, and certify the engine for one checkpoint."""
        self._restore_engine_from_shard(engine, context.shard_key, context.instrument)
        engine_key = self._build_engine_key(
            context.instrument,
            context.exchange,
            context.strategy_tag if context.strategy_tag else context.mode,
            context.wallet_public_id,
        )
        self._register_recovered_engine(engine_key, engine)
        if context.shard_key not in self._projection_identities:
            await self._record_checkpoint_failure(
                context.shard_key, context.wallet_public_id, checkpoint, now=context.now
            )
        elif certain:
            self._trusted_recovery_shards.add(context.shard_key)
        logger.info(
            f"ZMQTrader: Recovered {engine_key} from checkpoint: "
            f"pos={engine.position_qty:.6f}, "
            f"entry={engine.entry_price}, "
            f"cash={engine.portfolio.cash:.2f}"
        )
        return engine_key

    async def _register_checkpoint_open_orders(
        self,
        checkpoint: TradeProjectionCheckpointRow,
        shard_key: str,
        now: datetime,
    ) -> None:
        """Register ``cid -> shard_key`` for each open command in a recovered checkpoint.

        Closes the gap where a still-open command is durable in the checkpoint /
        ``trade_commands`` table but its active ``Order`` row is unrecoverable, so
        the active-order recovery pass never registers it and the N>1 CID filter
        would hard-drop the order's fills. Each command is registered ONLY when
        its own persisted ``shard_key`` equals this checkpoint's shard, so a
        stale or foreign command can never claim a foreign shard.

        Args:
            checkpoint: The owned checkpoint row being recovered.
            shard_key: This checkpoint's shard key (the owning engine's key).
            now: Bitemporal ``as_of`` anchor for the command lookups.
        """
        raw_command_ids: list[object] = json.loads(checkpoint["open_command_ids"] or "[]")
        for command_public_id in raw_command_ids:
            if not isinstance(command_public_id, str):
                continue
            command = await self.repository.get_trade_command_by_public_id(
                command_public_id, as_of=now
            )
            if command is None:
                continue
            client_order_id = command["client_order_id"]
            if client_order_id and command["shard_key"] == shard_key:
                self._register_order_shard_key(
                    client_order_id, shard_key, command.get("wallet_public_id") or ""
                )

    async def _resolve_checkpoint_wallet_public_id(
        self,
        shard_key: str,
        wallet_short: str,
        as_of: datetime,
    ) -> str:
        """Resolve checkpoint wallet attribution from temporal DB state."""
        if not wallet_short:
            return ""
        temporal_wallet_public_id = await self._lookup_checkpoint_wallet_public_id(
            wallet_short,
            as_of,
        )
        if temporal_wallet_public_id:
            return temporal_wallet_public_id
        wallet_public_id = self._wallet_short_to_id.get(wallet_short, "")
        if wallet_public_id:
            return wallet_public_id
        logger.warning(
            f"ZMQTrader: Checkpoint shard_key {shard_key} carries unknown "
            f"wallet_short '{wallet_short}' (wallet credential rotated, "
            f"deactivated, or wallet_credentials cache stale). Recovering "
            f"with empty wallet attribution; consider clearing this stale "
            f"checkpoint via the recovery tooling once the wallet status "
            f"is confirmed."
        )
        return ""

    async def _lookup_checkpoint_wallet_public_id(
        self,
        wallet_short: str,
        as_of: datetime,
    ) -> str:
        """Resolve a checkpoint wallet short through the repository at ``as_of``."""
        if not isinstance(self.repository, SQLAlchemyRepository):
            return ""
        try:
            return (
                await self.repository.resolve_wallet_public_id_by_short(wallet_short, as_of) or ""
            )
        except Exception as exc:
            logger.warning(
                f"ZMQTrader: failed temporal wallet_short lookup for "
                f"'{wallet_short}' at {as_of.isoformat()}: {exc}"
            )
            return ""

    async def _load_checkpoint_delta_events(
        self,
        checkpoint: TradeProjectionCheckpointRow,
        shard_key: str,
    ) -> list[VenueEventRow] | None:
        """Load post-checkpoint venue events, or ``None`` if full replay should take over."""
        watermark = checkpoint["last_venue_event_id"]
        if watermark is None:
            logger.info(
                f"ZMQTrader: Checkpoint for {shard_key} has no watermark, "
                f"falling back to full replay"
            )
            return None
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        try:
            return await self.repository.get_venue_events_after(
                shard_key=shard_key,
                after_id=watermark,
            )
        except Exception as e:
            logger.error(
                f"ZMQTrader: Failed delta replay for {shard_key}: {e}, "
                f"will fall back to full replay"
            )
            return None

    def _restore_trade_service_from_checkpoint(
        self,
        checkpoint: TradeProjectionCheckpointRow,
        shard_key: str,
        delta_events: list[VenueEventRow],
        *,
        pool_spot_financing: SpotPoolFinancing | None = None,
        cash_fill_log: CashFillLog = UNKNOWN_CASH_FILL_LOG,
    ) -> None:
        """Restore TradeService state from one checkpoint plus delta venue events."""
        seen_exec_ids_raw: list[object] = json.loads(checkpoint["seen_exec_ids"] or "[]")
        open_command_ids_raw: list[object] = json.loads(checkpoint["open_command_ids"] or "[]")
        seen_ids: OrderedDict[str, None] = OrderedDict.fromkeys(
            exec_id for exec_id in seen_exec_ids_raw if isinstance(exec_id, str)
        )
        open_command_ids = [
            command_public_id
            for command_public_id in open_command_ids_raw
            if isinstance(command_public_id, str)
        ]
        self.trade_service.restore_from_checkpoint(
            shard_key=shard_key,
            position_qty=checkpoint["position_qty"],
            entry_price=checkpoint["entry_price"],
            cash=checkpoint["cash"],
            peak_equity=checkpoint["peak_equity"],
            realized_pnl=checkpoint["realized_pnl"],
            turnover=checkpoint["turnover"],
            last_venue_event_id=checkpoint["last_venue_event_id"] or 0,
            open_command_ids=open_command_ids,
            seen_exec_ids=seen_ids,
            position_opened_at=checkpoint.get("position_opened_at"),
        )
        if pool_spot_financing is not None:
            self.trade_service._shards[shard_key].pool_spot_financing = pool_spot_financing
        self.trade_service._shards[shard_key].cash_fill_log = cash_fill_log
        for event in delta_events:
            self.trade_service.apply_venue_event(event)
        if delta_events:
            logger.info(f"ZMQTrader: Replayed {len(delta_events)} delta events for {shard_key}")
        seed = checkpoint["last_venue_event_id"] or 0
        if delta_events:
            seed = max(seed, *(event["id"] for event in delta_events))
        self._consumed_venue_event_watermarks[shard_key] = seed

    async def _correct_checkpoint_fill_gap(
        self,
        shard_key: str,
        wallet_public_id: str,
        exchange_str: str,
        mode_str: str,
        now: datetime,
        checkpoint: TradeProjectionCheckpointRow | None = None,
    ) -> bool:
        """Overlay a chronological venue-event replay when a checkpoint shard dropped a fill.

        The scalar checkpoint watermark can advance past a recorded-but-
        unconsumed fill when a LATER consumed fill (cross-order on the same
        shard) resolved a higher venue-event id; delta replay (``id >
        watermark``) then skips the dropped fill, so the restored snapshot is
        short its quantity (R9). When the shard's recorded gross fills exceed
        its consumed fills, this re-derives the fill-derived state from a
        full id-ordered venue-event replay and overlays ONLY those fields,
        leaving command identity and ``peak_equity`` exactly as the checkpoint
        restore set them. Gated to non-funding shards: a funding shard's cash
        carries pre-checkpoint accruals a from-scratch replay cannot rebuild,
        so it is left to status-quo recovery and logged.

        Args:
            shard_key: Recovered checkpoint shard.
            wallet_public_id: Resolved owning wallet (for the funding gate).
            exchange_str: Shard exchange (for the funding gate).
            mode_str: Execution mode (for the funding gate).
            now: Recovery anchor for the temporal queries.
            checkpoint: The recovered checkpoint row; a fill-bearing
                checkpoint must be backed by durable exact-shard fill
                evidence before the no-gap branch certifies it.

        Returns:
            True when the shard's fill state is CERTAIN (no gap with
            attributable durable evidence, or the gap was corrected);
            False when the state remains uncertain (funding-gated
            status-quo, missing/unattributable evidence, or a failed
            correction) — the projection rebuild must not certify such
            a shard as truth.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return True
        context = CheckpointGapContext(
            shard_key=shard_key,
            wallet_public_id=wallet_public_id,
            exchange=exchange_str,
            mode=mode_str,
            now=now,
            checkpoint=checkpoint,
        )
        try:
            return await self._correct_checkpoint_fill_gap_from_repository(context)
        except Exception as e:
            logger.error(
                f"ZMQTrader: fill-gap correction failed for {shard_key}: {e}; "
                f"leaving checkpoint-restored state in place"
            )
            return False

    async def _correct_checkpoint_fill_gap_from_repository(
        self,
        context: CheckpointGapContext,
    ) -> bool:
        """Read durable gap evidence and apply a sound overlay when needed."""
        repository = cast(SQLAlchemyRepository, self.repository)
        if not await repository.shard_has_fill_gap(context.shard_key, context.now):
            return await self._checkpoint_fill_evidence_certain(
                context.shard_key,
                context.wallet_public_id,
                context.checkpoint,
                now=context.now,
            )
        if await repository.shard_has_accruals(
            context.wallet_public_id,
            context.exchange,
            context.mode,
            context.now,
        ):
            logger.warning(
                f"ZMQTrader: {context.shard_key} has a recorded>consumed fill gap but carries "
                f"funding accruals; leaving to status-quo recovery (R9 rebuild is "
                f"spot-scoped, futures funding cash cannot be reconstructed from venue "
                f"events)"
            )
            return False
        events = await repository.get_venue_events_after(context.shard_key, 0)
        return await self._overlay_checkpoint_fill_gap(context, events)

    async def _gap_replay_safe(
        self,
        shard_key: str,
        wallet: str,
        events: list[VenueEventRow],
        context: CheckpointGapContext | None = None,
        *,
        candidate_anchors: Sequence[datetime] = (),
    ) -> bool:
        """Quarantine incomplete venue histories before replacing any existing exposure."""
        checkpoint = context.checkpoint if context is not None else None
        try:
            aliases = set(json.loads(checkpoint["seen_exec_ids"] or "[]")) if checkpoint else set()
            if shard_key in self.trade_service.known_shard_keys():
                aliases.update(self.trade_service._shards[shard_key].seen_exec_ids)
            if await replay_covers_executions(
                cast(SQLAlchemyRepository, self.repository), shard_key, wallet, events, aliases
            ):
                return True
        except Exception as exc:
            if isinstance(exc, ExecutionChainError):
                self._recovery_certification_failed = True
            logger.error("ZMQTrader: execution coverage lookup failed on {}: {}", shard_key, exc)
        logger.error(
            "ZMQTrader: incomplete venue replay on {}; holding for reconciliation", shard_key
        )
        self._trusted_recovery_shards.discard(shard_key)
        self._consumed_venue_event_watermarks[shard_key] = (
            (checkpoint["last_venue_event_id"] or 0) if checkpoint else 0
        )
        if context is not None:
            await self._record_checkpoint_failure(
                shard_key, wallet, checkpoint, now=context.now, events=events
            )
        else:
            await self._record_recovery_shard_failure(
                shard_key, durable_wallet_public_id=wallet, candidate_anchors=candidate_anchors
            )
        return False

    async def _overlay_checkpoint_fill_gap(
        self,
        context: CheckpointGapContext,
        events: list[VenueEventRow],
    ) -> bool:
        """Validate and overlay a checkpoint's complete durable fill history."""
        foreign_events = [
            event
            for event in events
            if event.get("wallet_public_id")
            and context.wallet_public_id
            and event["wallet_public_id"] != context.wallet_public_id
        ]
        if foreign_events:
            logger.warning(
                f"ZMQTrader: {context.shard_key} full-history gap replay carries "
                f"{len(foreign_events)} events from a DIFFERENT full wallet "
                f"(suffix-twin collision) — failing the whole projection "
                f"certification and leaving checkpoint state in place"
            )
            self._recovery_certification_failed = True
            return False
        parsed = self._parse_shard_key(context.shard_key)
        gap_fills = [event for event in events if event.get("event_type") == "fill_observed"]
        if parsed is not None and not self._venue_events_match_shard(
            events, parsed[0], parsed[1], parsed[2]
        ):
            logger.warning(
                f"ZMQTrader: {context.shard_key} full-history gap replay carries events "
                f"whose exchange/instrument/mode CONTRADICT the shard identity — "
                f"failing the whole projection certification and leaving "
                f"checkpoint state in place"
            )
            self._recovery_certification_failed = True
            return False
        await self._enrich_futures_multipliers(self._unreviewed_fill_events(gap_fills))
        if not self._fill_events_sound(self._unreviewed_fill_events(gap_fills)):
            logger.warning(
                f"ZMQTrader: {context.shard_key} full-history gap replay carries malformed "
                f"or identity-conflicting fill payloads — leaving the identity "
                f"UNCERTIFIED (an attributable malformed row quarantines only its "
                f"own identity, not the whole node)"
            )
            await self._record_checkpoint_failure(
                context.shard_key,
                context.wallet_public_id,
                context.checkpoint,
                now=context.now,
                events=events,
            )
            return False
        attributed = {
            str(event.get("wallet_public_id") or "")
            for event in gap_fills
            if event.get("wallet_public_id")
        }
        fully_attributed = (
            bool(context.wallet_public_id)
            and attributed == {context.wallet_public_id}
            and all(event.get("wallet_public_id") for event in gap_fills)
        )
        if not fully_attributed:
            logger.warning(
                f"ZMQTrader: {context.shard_key} full-history gap replay is not fully "
                f"wallet-attributable (resolved {context.wallet_public_id or '?'}, evidence "
                f"{sorted(attributed) or '?'}) — leaving UNCERTIFIED rather than "
                f"overlaying unattributed fills"
            )
            return False
        events = self._bookable_recovery_events(events)
        if not await self._gap_replay_safe(
            context.shard_key, context.wallet_public_id, events, context
        ):
            return False
        await self._resolve_contract_fill_units(events)
        await self._resolve_spot_fill_financing(events)
        projection = await self._project_fills_or_quarantine(
            context.shard_key,
            events,
            wallet_public_id=context.wallet_public_id or None,
            anchor=context,
        )
        if projection is None:
            return False
        self.trade_service.overlay_fill_state(context.shard_key, projection)
        self._consumed_venue_event_watermarks[context.shard_key] = (
            events[-1]["id"] if events else projection["last_venue_event_id"]
        )
        logger.warning(
            f"ZMQTrader: corrected dropped fill on checkpoint shard "
            f"{context.shard_key} via venue-event overlay "
            f"(pos={projection['position_qty']:.6f}, cash={projection['cash']:.2f})"
        )
        return True

    async def _checkpoint_fill_evidence_certain(
        self,
        shard_key: str,
        wallet_public_id: str,
        checkpoint: TradeProjectionCheckpointRow | None,
        *,
        now: datetime | None = None,
    ) -> bool:
        """Validate durable fill evidence behind a no-gap checkpoint.

        The gap detector reads "no gap" for a shard with ZERO recorded
        fill events, so a poisoned checkpoint that carries fill state
        the exact shard never durably observed (e.g. a phantom sibling
        minted by a pre-lineage recovery) would certify while the true
        shard replays the same fills — double counting both. The exact
        shard's FULL durable history is therefore inspected for EVERY
        checkpoint: whenever durable fills exist, the events must match
        the shard identity, carry sound payloads, be attributed to
        exactly the checkpoint's full wallet, and fold to the restored
        state (position, entry, realized PnL, turnover, opening
        timestamp, watermark, and fill identities) — a FLAT checkpoint
        gets no bypass, because a corrupted flat row would otherwise
        silently close a real durable position. Missing evidence is
        only acceptable for a checkpoint that is itself not
        fill-bearing (position, realized PnL, and turnover all zero —
        every fill moves turnover; the venue-event watermark is
        deliberately not consulted because non-fill events advance it,
        and demanding fill evidence for a shard that never filled would
        permanently uncertify honest order-only shards). Missing or
        unattributable evidence for a fill-bearing checkpoint leaves
        the shard uncertified (visible-stale); a foreign or mixed
        wallet, an identity or payload contradiction, or a replay
        digest mismatch fails the whole projection certification.

        Args:
            shard_key: Recovered checkpoint shard.
            wallet_public_id: The checkpoint's resolved full wallet.
            checkpoint: The recovered checkpoint row; ``None`` (legacy
                direct calls) is treated as not fill-bearing.
            now: Catalog snapshot time for recovery failure attribution.

        Returns:
            True when the checkpoint is certification-eligible on the
            no-gap branch; False when it must stay uncertified.
        """
        if checkpoint is None:
            return True
        fill_bearing = any(
            (
                float(checkpoint.get("position_qty") or 0.0),
                float(checkpoint.get("realized_pnl") or 0.0),
                float(checkpoint.get("turnover") or 0.0),
            )
        )
        evidence_repository = self.repository
        if not isinstance(evidence_repository, SQLAlchemyRepository):
            return True
        events = await evidence_repository.get_venue_events_after(shard_key, 0)
        if not isinstance(events, list):
            logger.warning(
                f"ZMQTrader: checkpoint {shard_key} fill-evidence query returned a "
                f"non-list shape — leaving UNCERTIFIED (a certification input must "
                f"fail closed, never open)"
            )
            return False
        fill_events = [event for event in events if event.get("event_type") == "fill_observed"]
        if not fill_events:
            return self._checkpoint_without_fill_evidence_certain(shard_key, fill_bearing)
        if not await self._checkpoint_fill_identity_certain(
            shard_key,
            wallet_public_id,
            checkpoint,
            events,
            now,
        ):
            return False
        if not self._checkpoint_fill_wallet_certain(shard_key, wallet_public_id, fill_events):
            return False
        return await self._checkpoint_fill_digest_certain(
            shard_key,
            wallet_public_id,
            checkpoint,
            self._bookable_recovery_events(events),
            now,
        )

    @staticmethod
    def _checkpoint_without_fill_evidence_certain(
        shard_key: str,
        fill_bearing: bool,
    ) -> bool:
        """Accept only empty checkpoints when exact-shard fill evidence is absent."""
        if not fill_bearing:
            return True
        logger.warning(
            f"ZMQTrader: checkpoint {shard_key} carries fill state but its "
            f"exact shard has NO durable fill events — leaving UNCERTIFIED "
            f"(fill state without exact-shard evidence cannot certify)"
        )
        return False

    async def _checkpoint_fill_identity_certain(
        self,
        shard_key: str,
        wallet_public_id: str,
        checkpoint: TradeProjectionCheckpointRow,
        events: list[VenueEventRow],
        now: datetime | None,
    ) -> bool:
        """Validate shard identity and fill payloads for checkpoint evidence."""
        fill_events = [event for event in events if event.get("event_type") == "fill_observed"]
        parsed = self._parse_shard_key(shard_key)
        if parsed is not None and not self._venue_events_match_shard(
            events, parsed[0], parsed[1], parsed[2]
        ):
            logger.warning(
                f"ZMQTrader: checkpoint {shard_key} durable events carry an "
                f"exchange/instrument/mode that CONTRADICTS the shard identity — "
                f"failing the whole projection certification"
            )
            self._recovery_certification_failed = True
            return False
        await self._enrich_futures_multipliers(self._unreviewed_fill_events(fill_events))
        if not self._fill_events_sound(self._unreviewed_fill_events(fill_events)):
            logger.warning(
                f"ZMQTrader: checkpoint {shard_key} durable fill payloads are "
                f"malformed or disagree under a shared venue identity — leaving the "
                f"identity UNCERTIFIED (an attributable malformed row quarantines "
                f"only its own identity, not the whole node)"
            )
            await self._record_checkpoint_failure(
                shard_key, wallet_public_id, checkpoint, now=now, events=events
            )
            return False
        return True

    def _checkpoint_fill_wallet_certain(
        self,
        shard_key: str,
        wallet_public_id: str,
        fill_events: list[VenueEventRow],
    ) -> bool:
        """Require checkpoint fill evidence to resolve to exactly one expected wallet."""
        wallets = {str(event.get("wallet_public_id") or "") for event in fill_events}
        attributed = {wallet for wallet in wallets if wallet}
        unattributed = any(not wallet for wallet in wallets)
        if wallet_public_id and attributed and attributed != {wallet_public_id}:
            logger.warning(
                f"ZMQTrader: checkpoint {shard_key} (wallet "
                f"{wallet_public_id}) is backed by fill evidence from "
                f"wallets {sorted(attributed)} — foreign or mixed durable "
                f"evidence CONTRADICTS the checkpoint; failing the whole "
                f"projection certification"
            )
            self._recovery_certification_failed = True
            return False
        if not wallet_public_id or unattributed or not attributed:
            logger.warning(
                f"ZMQTrader: checkpoint {shard_key} fill evidence is not fully "
                f"wallet-attributable — leaving UNCERTIFIED"
            )
            return False
        return True

    async def _checkpoint_fill_digest_certain(
        self,
        shard_key: str,
        wallet_public_id: str,
        checkpoint: TradeProjectionCheckpointRow,
        events: list[VenueEventRow],
        now: datetime | None = None,
    ) -> bool:
        """Require restored fill state to equal the durable full-history fold."""
        try:
            projection, rollovers = await self._checkpoint_fill_projection(
                shard_key, wallet_public_id, checkpoint, events
            )
        except AmbiguousSpotFinancingError, UnusableFillAmountError:
            await self._record_checkpoint_failure(
                shard_key, wallet_public_id, checkpoint, now=now, events=events
            )
            return False
        shard = self.trade_service._get_or_create_shard(shard_key)
        aliases_certain = aliases_cover_same_fills(
            shard.seen_exec_ids, projection["seen_exec_ids"], events
        )
        verified = replace(shard, seen_exec_ids=projection["seen_exec_ids"].copy())
        if not aliases_certain or not self._fill_digest_matches(verified, projection):
            logger.warning(
                f"ZMQTrader: checkpoint {shard_key} restored fill state "
                f"(pos={shard.position.position_qty}, "
                f"cash={shard.cash}, "
                f"realized={shard.position.realized_pnl}, "
                f"turnover={shard.turnover}, "
                f"aliases_certain={aliases_certain}, "
                f"seen_exec_ids={sorted(shard.seen_exec_ids)}) "
                f"CONTRADICTS the full replay of its "
                f"durable venue events (pos={projection['position_qty']}, "
                f"cash={projection['cash']}, "
                f"realized={projection['realized_pnl']}, "
                f"turnover={projection['turnover']}, "
                f"seen_exec_ids={sorted(projection['seen_exec_ids'])}) — failing the whole "
                f"projection certification"
            )
            self._recovery_certification_failed = True
            return False
        shard.seen_exec_ids = verified.seen_exec_ids
        shard.seen_exec_fingerprints = dict(projection.get("seen_exec_fingerprints", {}))
        shard.cash_fill_log = projection.get("cash_fill_log", UNKNOWN_CASH_FILL_LOG)
        self.trade_service.restore_fee_accounting(
            shard_key,
            fee_accounting_incomplete=bool(projection.get("fee_accounting_incomplete", False)),
            unpriced_fees=projection.get("unpriced_fees", {}),
        )
        if rollovers:
            self._verified_checkpoint_rollovers[shard_key] = rollovers
        return True

    @cached_property
    def _verified_checkpoint_rollovers(self) -> dict[str, list[AccrualLedgerRow]]:
        """Retain complete ledger evidence only after exact checkpoint verification."""
        return {}

    async def _checkpoint_fill_projection(
        self,
        shard_key: str,
        wallet_public_id: str,
        checkpoint: TradeProjectionCheckpointRow,
        events: list[VenueEventRow],
    ) -> tuple[FillProjection, list[AccrualLedgerRow]]:
        """Include only fully identified historical spot rollover charges.

        Forward replay preserves the original floating-point subtraction;
        neither cash nor realized PnL receives a tolerance or a skipped check.
        Every current ledger row must be represented, avoiding reliance on a
        coordinator-clock cutoff as a substitute for an accrual watermark.
        Unsupported histories retain the strict fill-only comparison and the
        existing accrual-certainty refusal.
        """
        await self._resolve_contract_fill_units(events)
        await self._resolve_spot_fill_financing(events)
        projection = self.trade_service.project_fill_state_from_events(events)
        try:
            repository = cast(SQLAlchemyRepository, self.repository)
            parsed = self._parse_shard_key(shard_key)
            if parsed is None or parsed[4] or not wallet_public_id:
                return projection, []
            instrument_public_id = await repository.get_instrument_public_id_by_symbol(
                native_symbol=parsed[1],
                exchange=parsed[0],
                as_of=checkpoint["checkpoint_at"],
            )
            if instrument_public_id is None:
                return projection, []
            if not await repository.shard_has_any_accruals(
                wallet_public_id, instrument_public_id, parsed[2], checkpoint["checkpoint_at"]
            ):
                return projection, []
            if await repository.get_shard_fill_financing(shard_key, wallet_public_id) != "spot":
                return projection, []
            rollovers = await repository.get_all_shard_accruals(
                wallet_public_id, instrument_public_id, parsed[2]
            )
            adjusted = project_legacy_spot_rollovers(projection, events, rollovers, checkpoint)
        except Exception:
            return projection, []
        return (adjusted, rollovers) if adjusted is not None else (projection, [])

    async def _checkpoint_rollover_ledger_unchanged(
        self, context: CheckpointRecoveryContext
    ) -> bool:
        """Recheck the complete ledger before granting accrual certainty."""
        repository = cast(SQLAlchemyRepository, self.repository)
        try:
            instrument_public_id = await repository.get_instrument_public_id_by_symbol(
                native_symbol=context.instrument,
                exchange=context.exchange,
                as_of=datetime.now(UTC),
            )
            if instrument_public_id is None:
                return False
            current = await repository.get_all_shard_accruals(
                context.wallet_public_id, instrument_public_id, context.mode
            )
        except Exception:
            return False
        return current == self._verified_checkpoint_rollovers[context.shard_key]

    def _fill_digest_matches(
        self,
        shard: ShardState,
        projection: FillProjection,
    ) -> bool:
        """Compare restored fill-derived state against a durable replay digest.

        The checkpoint fold and a chronological replay of the SAME
        durable events execute identical floating-point operations in
        identical order, so an honest restored shard matches the replay
        EXACTLY — any drift, however small, means the restored state
        folded something the durable plane never recorded (a 5e-10
        drift already flips the projection writer's non-flat boundary).
        Position, entry, realized PnL, turnover, the opening timestamp,
        and the venue-event watermark must all agree. Cash must also
        agree, including any exactly proven legacy rollover costs. Non-finite
        values never match (a NaN/inf checkpoint is corruption). Fill
        identity sets must agree, and a side at the 10k LRU dedup cap
        is SATURATED — completeness is undecidable there, so it never
        matches (quarantine over guesswork).
        """
        numeric_pairs = (
            (shard.position.position_qty, projection["position_qty"]),
            (shard.position.realized_pnl, projection["realized_pnl"]),
            (shard.turnover, projection["turnover"]),
        )
        if not all(self._finite_values_match(*pair) for pair in numeric_pairs):
            return False
        if not self._finite_values_match(shard.cash, projection["cash"]):
            return False
        restored_entry = shard.position.entry_price
        replayed_entry = projection["entry_price"]
        if not self._optional_finite_values_match(restored_entry, replayed_entry):
            return False
        metadata_matches = (
            shard.position.position_opened_at == projection["position_opened_at"]
            and shard.last_venue_event_id == projection["last_venue_event_id"]
        )
        if not metadata_matches:
            return False
        restored_seen = set(shard.seen_exec_ids)
        replayed_seen = set(projection["seen_exec_ids"])
        identity_cap = 10_000
        identities_complete = (
            len(restored_seen) < identity_cap and len(replayed_seen) < identity_cap
        )
        return identities_complete and restored_seen == replayed_seen

    @staticmethod
    def _finite_values_match(restored: float, replayed: float) -> bool:
        """Return whether two finite fill-derived values match exactly."""
        return (
            math.isfinite(restored)
            and math.isfinite(replayed)
            and math.isclose(restored, replayed, rel_tol=0.0, abs_tol=0.0)
        )

    @classmethod
    def _optional_finite_values_match(
        cls,
        restored: float | None,
        replayed: float | None,
    ) -> bool:
        """Return whether two optional finite fill-derived values match exactly."""
        if restored is None or replayed is None:
            return restored is replayed
        return cls._finite_values_match(restored, replayed)

    @staticmethod
    def _fill_events_sound(fill_events: list[VenueEventRow]) -> bool:
        """Validate durable fill payloads before any replay consumes them.

        Three guarantees: every fill carries finite, positive economics
        (a zero/negative/non-finite size or price, or a non-finite fee, is
        a corrupted row —
        folding it would fabricate position state); every fill carries a
        canonical ``buy``/``sell`` side (``venue_events.side`` is nullable
        and — unlike every other side-bearing table — carries no CHECK
        constraint, so a NULL or foreign side reaches recovery; the fill
        fold skips the position/cash update for an unknown side while
        still booking turnover, folding to a phantom-flat state that the
        exact-replay digest would then happily certify); and rows sharing
        a venue identity key (``exec_id`` or ``trade_id``) agree on their
        payload — the replay dedup keeps the FIRST row per identity, so a
        conflicting duplicate would otherwise be silently laundered into
        whichever row happened to be recorded first. For live rows, a
        shared alias also requires the same client and native order.
        """
        try:
            require_agreeing_cash_fill_times(fill_events)
        except AmbiguousSpotFinancingError:
            return False
        payload_by_key: dict[str, tuple[float, float, str, float, str]] = {}
        live_owner_by_key: dict[str, tuple[str | None, str | None]] = {}
        for event in fill_events:
            fill_size = event.get("fill_size")
            fill_price = event.get("fill_price")
            side = str(event.get("side") or "").lower()
            if (
                fill_size is None
                or fill_price is None
                or not fill_amounts_are_usable(
                    fill_size,
                    fill_price,
                    event.get("fee"),
                    context=FillUsabilityContext(
                        instrument=event["instrument"],
                        exchange=event["exchange"],
                        side=side,
                        fee_asset=event.get("fee_asset"),
                        multiplier=parse_positive_decimal(event.get("linear_contract_size")),
                    ),
                )
                or not optional_cumulative_fill_size_is_usable(event.get("cum_fill_size"))
                or side not in (TradeSideEnum.BUY, TradeSideEnum.SELL)
            ):
                return False
            raw_fee = event.get("fee")
            fee_val = float(raw_fee) + 0.0 if isinstance(raw_fee, int | float) else 0.0
            payload = (
                float(fill_size),
                float(fill_price),
                side,
                fee_val,
                str(event.get("fee_asset") or ""),
            )
            for key in (event.get("exec_id"), event.get("trade_id")):
                if not key:
                    continue
                existing = payload_by_key.setdefault(str(key), payload)
                if existing != payload:
                    return False
                if event.get("mode") == ExecutionModeEnum.LIVE:
                    owner = (event.get("client_order_id"), event.get("exchange_order_id"))
                    if live_owner_by_key.setdefault(str(key), owner) != owner:
                        return False
        return True

    async def _recover_venue_event_gaps(self, now: datetime) -> None:
        """Rebuild non-checkpoint shards whose recorded fills were never consumed.

        Third recovery pass (R9). The execution-replay pass groups by, and
        early-returns on, the ``executions`` table, so a shard that has
        ``fill_observed`` venue events but no execution rows (a fill recorded
        before a publish that never completed) is never visited and its
        quantity is permanently dropped. This pass discovers every owned shard
        with fill events that was NOT recovered from a checkpoint, and rebuilds
        the non-funding, gapped ones chronologically from the durable venue
        plane. Idempotent: re-corrects execution-group shards that also carry a
        gap, and re-runs exactly on later restarts.

        Args:
            now: Recovery anchor for the temporal queries.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        try:
            shard_keys = await self.repository.get_shard_keys_with_fills()
        except Exception as e:
            if isinstance(
                e, OSError | DBAPIError
            ) and self.repository._is_transient_db_connection_error(e):
                raise
            logger.error(f"ZMQTrader: Failed to query shards with fills for gap recovery: {e}")
            self._recovery_certification_failed = True
            return
        for shard_key in shard_keys:
            if not self._venue_gap_shard_is_local(shard_key):
                continue
            await self._recover_venue_event_gap(shard_key, now)

    def _venue_gap_shard_is_local(self, shard_key: str) -> bool:
        """Return whether a venue-only gap belongs to this coordinator."""
        checkpoint_recovered = shard_key in self._checkpoint_recovered_shard_keys
        foreign = self._ownership is not None and not self._ownership.owns(shard_key)
        return not checkpoint_recovered and not foreign

    async def _recover_venue_event_gap(self, shard_key: str, now: datetime) -> None:
        """Recover one venue-only gap without blocking the remaining shards."""
        scopes = getattr(self, "_gap_recovery_scopes", None)
        if scopes is None:
            scopes = {}
            self._gap_recovery_scopes = scopes
        try:
            rebuilt = await self._rebuild_shard_if_gapped(shard_key, now)
            if not rebuilt:
                return
            if shard_key in self._projection_identities:
                self._trusted_recovery_shards.add(shard_key)
            else:
                wallet_id, anchor, candidates = scopes.get(shard_key, (None, now, ()))
                await self._record_recovery_shard_failure(
                    shard_key,
                    durable_wallet_public_id=wallet_id,
                    anchor=anchor,
                    candidate_anchors=candidates,
                )
        except Exception as e:
            logger.error(
                f"ZMQTrader: venue-event gap rebuild failed for {shard_key}: {e}; skipping"
            )
            self._trusted_recovery_shards.discard(shard_key)
            wallet_id, anchor, candidates = scopes.get(shard_key, (None, now, ()))
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=wallet_id,
                anchor=anchor,
                candidate_anchors=candidates,
            )
        finally:
            scopes.pop(shard_key, None)

    def _venue_events_match_shard(
        self,
        events: list[VenueEventRow],
        exchange_str: str,
        instrument: str,
        mode_str: str,
    ) -> bool:
        """Verify a shard's venue events agree with its parsed identity.

        A rebuild replays these events verbatim, so an event whose own
        exchange, instrument, or mode field contradicts the shard key's
        parsed identity would launder a foreign identity into the shard
        state. Empty fields (legacy rows) are tolerated — absence of
        evidence is handled by the wallet-attribution gates — but a
        present, disagreeing field is a contradiction.
        """
        for event in events:
            event_exchange = str(event.get("exchange") or "")
            event_instrument = str(event.get("instrument") or "")
            event_mode = str(event.get("mode") or "")
            if event_exchange and event_exchange != exchange_str:
                return False
            if event_instrument and event_instrument != instrument:
                return False
            if event_mode and event_mode != mode_str:
                return False
        return True

    async def _rebuild_shard_if_gapped(self, shard_key: str, now: datetime) -> bool:
        """Rebuild one owned, non-funding, gapped shard from its venue-event history.

        All fallible DB reads (gap check, venue-event fetch, wallet
        resolve, accruals, engine create) complete BEFORE any live
        mutation (``reset_shard`` + replay), so the fail-soft handler in
        :meth:`_recover_venue_event_gaps` can never leave a half-wiped
        shard when a read raises. The durable events are validated
        BEFORE an engine is selected: their exchange/instrument/mode
        must match the parsed shard identity, their fill payloads must
        be sound, their wallets must be unmixed and agree with the
        resolved wallet, EVERY fill must carry a full wallet resolving
        to exactly one owner (an unattributed history must never adopt
        an incumbent's wallet just because that twin happens to be
        running), and any incumbent engine on the shard STRING must
        carry the same FULL wallet — suffix twins legally share the
        string, and replaying wallet A's events into twin B's engine
        would corrupt B's position.

        Returns:
            True when the shard was rebuilt to CERTAIN state (the caller
            certifies it for the projection rebuild); False when nothing
            was rebuilt — including the funding-gated and
            unresolved-engine gates, which additionally REVOKE any trust
            an earlier execution replay granted, because the shard is
            provably gapped.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        context = await self._load_gap_recovery_context(shard_key, now)
        if context is None:
            return False
        recovery_anchors = self._event_recovery_anchors(context.events, now)
        recovery_anchor = recovery_anchors[0]
        scopes = getattr(self, "_gap_recovery_scopes", None)
        if scopes is not None:
            scopes[shard_key] = (
                context.effective_wallet or None,
                recovery_anchor,
                recovery_anchors,
            )
        try:
            resolved_engine = await self._resolve_gap_recovery_engine(context, recovery_anchor)
            if resolved_engine is None:
                return False
            engine, created = resolved_engine
            if await self._has_conflicting_symbol_lineage(engine, recovery_anchors):
                return False
            raw_has_fills = any(e["event_type"] == "fill_observed" for e in context.events)
            bookable_events = self._bookable_recovery_events(context.events)
            if raw_has_fills and not any(
                e["event_type"] == "fill_observed" for e in bookable_events
            ):
                return False
            context = replace(context, events=bookable_events)
            if not await self._gap_replay_safe(
                shard_key,
                context.effective_wallet,
                context.events,
                candidate_anchors=recovery_anchors,
            ):
                return False
            await self._resolve_contract_fill_units(context.events)
            await self._resolve_spot_fill_financing(context.events)
            if (
                await self._project_fills_or_quarantine(
                    shard_key,
                    context.events,
                    wallet_public_id=context.effective_wallet or None,
                    anchor=recovery_anchor,
                    candidate_anchors=recovery_anchors,
                )
                is None
            ):
                self._trusted_recovery_shards.discard(shard_key)
                return False
            self._apply_gap_recovery(context, engine, created=created)
        except Exception as e:
            logger.error(
                f"ZMQTrader: venue-event gap rebuild failed for {shard_key}: {e}; skipping"
            )
            self._trusted_recovery_shards.discard(shard_key)
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=context.effective_wallet or None,
                anchor=recovery_anchor,
                candidate_anchors=recovery_anchors,
            )
            return False
        return True

    async def _load_gap_recovery_context(
        self,
        shard_key: str,
        now: datetime,
    ) -> GapRecoveryContext | None:
        """Load and validate every durable input before a gap rebuild mutates state."""
        repository = cast(SQLAlchemyRepository, self.repository)
        parsed_shard = self._parse_shard_key(shard_key)
        if parsed_shard is None:
            logger.warning(f"ZMQTrader: Invalid shard_key for gap recovery: {shard_key}, skipping")
            self._trusted_recovery_shards.discard(shard_key)
            await self._record_recovery_shard_failure(shard_key)
            return None
        exchange_str, instrument, mode_str, wallet_short, strategy_tag = parsed_shard
        if not await repository.shard_has_fill_gap(shard_key, now):
            return None
        events = await repository.get_venue_events_after(shard_key, 0)
        if not self._venue_events_match_shard(events, exchange_str, instrument, mode_str):
            logger.warning(
                f"ZMQTrader: {shard_key} venue-only rebuild carries events whose "
                f"exchange/instrument/mode CONTRADICT the shard identity — failing "
                f"the whole projection certification and skipping the rebuild"
            )
            self._recovery_certification_failed = True
            self._trusted_recovery_shards.discard(shard_key)
            return None
        recovery_anchors = self._event_recovery_anchors(events, now)
        recovery_anchor = recovery_anchors[0]
        effective_wallet = await self._validated_gap_recovery_wallet(
            shard_key,
            wallet_short,
            events,
            recovery_anchor,
        )
        if effective_wallet is None:
            return None
        try:
            has_accruals = await repository.shard_has_accruals(
                effective_wallet,
                exchange_str,
                mode_str,
                now,
            )
        except Exception as e:
            logger.error(
                f"ZMQTrader: venue-event gap accrual check failed for {shard_key}: {e}; skipping"
            )
            self._trusted_recovery_shards.discard(shard_key)
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=effective_wallet,
                anchor=recovery_anchor,
                candidate_anchors=recovery_anchors,
            )
            return None
        if has_accruals:
            logger.warning(
                f"ZMQTrader: {shard_key} has a venue-event fill gap but carries funding "
                f"accruals; leaving to status-quo recovery (R9 rebuild is spot-scoped)"
            )
            self._trusted_recovery_shards.discard(shard_key)
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=effective_wallet,
                anchor=recovery_anchor,
                candidate_anchors=recovery_anchors,
            )
            return None
        return GapRecoveryContext(
            shard_key=shard_key,
            exchange=exchange_str,
            instrument=instrument,
            mode=mode_str,
            strategy_tag=strategy_tag,
            events=events,
            effective_wallet=effective_wallet,
        )

    async def _validated_gap_recovery_wallet(
        self,
        shard_key: str,
        wallet_short: str,
        events: list[VenueEventRow],
        now: datetime,
    ) -> str | None:
        """Resolve one fully attributed durable wallet for a venue-only gap."""
        event_wallets = {
            event["wallet_public_id"] for event in events if event.get("wallet_public_id")
        }
        wallet_public_id = await self._resolve_checkpoint_wallet_public_id(
            shard_key, wallet_short, now
        )
        if len(event_wallets) > 1 or (
            wallet_public_id and event_wallets and wallet_public_id not in event_wallets
        ):
            logger.warning(
                f"ZMQTrader: {shard_key} venue-only rebuild spans wallets "
                f"{sorted(event_wallets)} (resolved {wallet_public_id or '?'}) — "
                f"failing the whole projection certification and skipping the rebuild"
            )
            self._recovery_certification_failed = True
            self._trusted_recovery_shards.discard(shard_key)
            return None
        rebuild_fills = [event for event in events if event.get("event_type") == "fill_observed"]
        await self._enrich_futures_multipliers(self._unreviewed_fill_events(rebuild_fills))
        if not self._fill_events_sound(self._unreviewed_fill_events(rebuild_fills)):
            logger.warning(
                f"ZMQTrader: {shard_key} venue-only rebuild carries malformed or "
                f"identity-conflicting fill payloads — leaving the identity "
                f"UNCERTIFIED (an attributable malformed row quarantines only its own "
                f"identity, not the whole node)"
            )
            self._trusted_recovery_shards.discard(shard_key)
            fallback_wallet = wallet_public_id or (
                next(iter(event_wallets)) if len(event_wallets) == 1 else ""
            )
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=fallback_wallet or None,
                anchor=now,
                candidate_anchors=self._event_recovery_anchors(events, now),
            )
            return None
        attributed_fill_wallets = {
            str(event.get("wallet_public_id") or "")
            for event in rebuild_fills
            if event.get("wallet_public_id")
        }
        effective_wallet = wallet_public_id or next(iter(attributed_fill_wallets), "")
        if (
            not effective_wallet
            or attributed_fill_wallets != {effective_wallet}
            or any(not (event.get("wallet_public_id") or "") for event in rebuild_fills)
        ):
            logger.warning(
                f"ZMQTrader: {shard_key} venue-only rebuild lacks a single fully "
                f"attributed durable fill wallet (resolved "
                f"{wallet_public_id or '?'}, evidence "
                f"{sorted(attributed_fill_wallets) or '?'}) — leaving UNCERTIFIED "
                f"instead of adopting an incumbent's wallet by topology"
            )
            self._trusted_recovery_shards.discard(shard_key)
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=effective_wallet or None,
                anchor=now,
                candidate_anchors=self._event_recovery_anchors(events, now),
            )
            return None
        return effective_wallet

    async def _resolve_gap_recovery_engine(
        self,
        context: GapRecoveryContext,
        now: datetime,
    ) -> tuple[TradingEngineService, bool] | None:
        """Select or create an engine that exactly matches durable gap evidence."""
        incumbents = [
            candidate
            for candidate in self.engines.values()
            if getattr(candidate, "_shard_key", None) == context.shard_key
        ]
        foreign_incumbents = [
            candidate
            for candidate in incumbents
            if context.effective_wallet
            and (getattr(candidate, "wallet_public_id", "") or "") != context.effective_wallet
        ]
        if foreign_incumbents or len(incumbents) > 1:
            logger.warning(
                f"ZMQTrader: {context.shard_key} venue-only rebuild would mutate an engine "
                f"whose FULL wallet disagrees with the durable evidence wallet "
                f"{context.effective_wallet or '?'} (suffix-twin collision on the shard "
                f"string) — failing the whole projection certification and skipping "
                f"the rebuild"
            )
            self._recovery_certification_failed = True
            self._trusted_recovery_shards.discard(context.shard_key)
            return None
        engine = incumbents[0] if incumbents else None
        created = engine is None
        if engine is None:
            engine = await self._create_engine_for_recovery(
                context.instrument,
                context.exchange,
                strategy_tag=context.strategy_tag,
                wallet_public_id=context.effective_wallet,
                operator_public_id="",
            )
        if engine is None or engine._shard_key != context.shard_key:
            logger.warning(
                f"ZMQTrader: gap-recovery could not resolve a matching engine for "
                f"{context.shard_key}, skipping"
            )
            self._trusted_recovery_shards.discard(context.shard_key)
            await self._record_recovery_shard_failure(
                context.shard_key,
                durable_wallet_public_id=context.effective_wallet,
                anchor=now,
                candidate_anchors=self._event_recovery_anchors(context.events, now),
            )
            return None
        return engine, created

    def _apply_gap_recovery(
        self,
        context: GapRecoveryContext,
        engine: TradingEngineService,
        *,
        created: bool,
    ) -> None:
        """Apply validated durable events and mirror the rebuilt shard into its engine."""
        self.trade_service.reset_shard(context.shard_key)
        for event in self.trade_service.dedup_fill_events(context.events):
            self.trade_service.apply_venue_event(event)
        last_id = context.events[-1]["id"] if context.events else 0
        self._consumed_venue_event_watermarks[context.shard_key] = last_id
        self._restore_engine_from_shard(engine, context.shard_key, context.instrument)
        if created:
            engine_key = self._build_engine_key(
                context.instrument,
                context.exchange,
                context.strategy_tag if context.strategy_tag else context.mode,
                context.effective_wallet,
            )
            self._register_recovered_engine(engine_key, engine)
        logger.warning(
            f"ZMQTrader: rebuilt {context.shard_key} from venue events "
            f"(recovered dropped fill): "
            f"pos={engine.position_qty:.6f}, entry={engine.entry_price}, "
            f"cash={engine.portfolio.cash:.2f}"
        )

    async def _replay_checkpoint_accruals(
        self,
        *,
        checkpoint: TradeProjectionCheckpointRow,
        now: datetime,
        instrument: str,
        exchange_str: str,
        mode_str: str,
        wallet_public_id: str,
        shard_key: str,
    ) -> bool:
        """Replay persisted accruals between ``checkpoint_at`` and ``now``.

        Returns:
            True when the accrual state is CERTAIN (nothing to replay,
            or the replay succeeded); False when it cannot be certified
            — a missing checkpoint anchor, an unresolvable instrument,
            or a failed replay all mean the shard's realized PnL may be
            short an accrual and the projection rebuild must not
            certify it as truth.
        """
        if shard_key in self._verified_checkpoint_rollovers:
            return True
        checkpoint_at = checkpoint.get("checkpoint_at")
        if checkpoint_at is None:
            logger.warning(
                f"ZMQTrader: accrual replay for {shard_key} has no checkpoint anchor; "
                f"accrual completeness cannot be certified"
            )
            return False
        try:
            instrument_public_id = await self.repository.get_instrument_public_id_by_symbol(
                native_symbol=instrument,
                exchange=exchange_str,
                as_of=now,
            )
            if instrument_public_id is None:
                logger.warning(
                    f"ZMQTrader: accrual replay for {shard_key} could not resolve the "
                    f"instrument; accrual completeness cannot be certified"
                )
                return False
            pending_accruals = await self.repository.get_accruals(
                instrument_public_id=instrument_public_id,
                mode=mode_str,
                range_start=checkpoint_at,
                range_end=now,
                wallet_public_id=wallet_public_id,
            )
            if not pending_accruals:
                return True
            parsed_shard = self._parse_shard_key(shard_key)
            if parsed_shard is not None and parsed_shard[4]:
                logger.warning(
                    f"ZMQTrader: {shard_key} has pending accruals but the accrual "
                    f"ledger carries no strategy-tag identity — replaying into a "
                    f"tagged paper sibling would double-count funding; leaving "
                    f"UNCERTIFIED"
                )
                return False
            self.trade_service.replay_funding_accruals(shard_key, pending_accruals)
            logger.info(
                "ZMQTrader: Replayed {} accruals for {}",
                len(pending_accruals),
                shard_key,
            )
            return True
        except Exception:
            logger.opt(exception=True).warning("ZMQTrader: Accrual replay failed for {}", shard_key)
            return False

    def _register_recovered_engine(
        self,
        engine_key: str,
        engine: TradingEngineService,
    ) -> None:
        """Register a recovered engine and refresh its liveness timestamp.

        The engine registry key is NOT injective (a strategy tag
        literally spelled like a mode collapses distinct shards onto
        one key), so a collision where the incumbent engine serves a
        DIFFERENT exact shard would silently mis-route later fills into
        the wrong shard and certify wrong PnL. Until the registry keys
        become injective (recorded residual), a detected collision
        fails the WHOLE projection certification and keeps the
        incumbent.
        """
        incumbent = self.engines.get(engine_key)
        if incumbent is not None and getattr(incumbent, "_shard_key", None) != engine._shard_key:
            logger.error(
                f"ZMQTrader: engine key {engine_key} collides across DISTINCT shards "
                f"({incumbent._shard_key} vs {engine._shard_key}) — fill routing is "
                f"ambiguous; failing the whole projection certification"
            )
            self._recovery_certification_failed = True
            return
        self.engines[engine_key] = engine
        self.last_signal_time[engine_key] = time.time()

    def _register_engine_for_lookup(self, engine: TradingEngineService) -> None:
        """Index an engine for O(1) fill dispatch.

        Adds the engine to:
        * ``_engines_by_scope`` keyed by
          ``(exchange, instrument, wallet_public_id)`` when the engine
          carries a wallet_public_id;
        * ``_engines_by_scope_legacy`` keyed by ``(exchange, instrument)``
          unconditionally so wallet-less fills still resolve.

        Registers ``_on_engine_pending_coid_change`` as the engine's
        ``pending_coid_listener`` so subsequent property assignments
        on ``engine.pending_client_order_id`` keep
        ``_engines_by_pending_coid`` consistent without scanning all
        engines on every fill.

        Defensive against partial-stub engines used in unit tests
        (e.g. StubEngine without ``exchange``/``wallet_public_id``): a
        missing attribute simply skips the corresponding scope index
        entry; the engine still wires into ``self.engines`` and the
        coid listener if those attributes exist.
        """
        exchange = getattr(engine, "exchange", None)
        instrument = getattr(engine, "instrument", None)
        wallet_public_id = getattr(engine, "wallet_public_id", "")
        if exchange is not None and instrument is not None:
            self._register_engine_scope_lookups(
                engine,
                exchange,
                instrument,
                wallet_public_id,
            )
        self._register_engine_pending_lookup(engine)
        self._register_projection_identity(engine)
        guard = getattr(self, "order_resolution", None)
        if guard is not None:
            engine.order_resolution = guard

    def _register_engine_scope_lookups(
        self,
        engine: TradingEngineService,
        exchange: OrderExchange,
        instrument: str,
        wallet_public_id: str,
    ) -> None:
        """Register legacy and wallet-specific scope indices for one engine."""
        legacy_key = (exchange, instrument)
        self._engines_by_scope_legacy.setdefault(legacy_key, engine)
        shard_key = getattr(engine, "_shard_key", None)
        if isinstance(shard_key, str) and shard_key:
            self._register_legacy_scope_shard(
                legacy_key,
                shard_key,
                wallet_public_id,
            )
        if not wallet_public_id:
            return
        scope_key = (exchange, instrument, wallet_public_id)
        self._engines_by_scope.setdefault(scope_key, engine)
        if isinstance(shard_key, str) and shard_key:
            self._register_wallet_scope_shard(scope_key, shard_key, wallet_public_id)

    def _register_legacy_scope_shard(
        self,
        scope_key: tuple[OrderExchange, str],
        shard_key: str,
        wallet_public_id: str,
    ) -> None:
        """Record the exact shard owner behind a legacy scope lookup."""
        legacy_shards = getattr(self, "_legacy_scope_shard_keys", None)
        if legacy_shards is None:
            legacy_shards = {}
            self._legacy_scope_shard_keys = legacy_shards
        legacy_shards.setdefault(scope_key, set()).add((shard_key, wallet_public_id or ""))

    def _register_wallet_scope_shard(
        self,
        scope_key: tuple[OrderExchange, str, str],
        shard_key: str,
        wallet_public_id: str,
    ) -> None:
        """Record the exact shard owner behind a wallet-specific scope lookup."""
        scope_shards = getattr(self, "_scope_shard_keys", None)
        if scope_shards is None:
            scope_shards = {}
            self._scope_shard_keys = scope_shards
        scope_shards.setdefault(scope_key, set()).add((shard_key, wallet_public_id))

    def _register_engine_pending_lookup(self, engine: TradingEngineService) -> None:
        """Index pending orders and retire dispatch routes when terminal holds end."""
        engine.terminal_fill_release_listener = self._retire_weak_order_route
        engine.pending_coid_listener = lambda old, new: self._on_engine_pending_coid_change(
            engine, old, new
        )
        current_pending = getattr(engine, "pending_client_order_id", None)
        if current_pending is not None:
            self._engines_by_pending_coid.setdefault(current_pending, engine)
        for client_id in getattr(engine, "pending_intents", ()):
            self._engines_by_pending_coid.setdefault(client_id, engine)

    def _register_projection_identity(self, engine: TradingEngineService) -> None:
        """First-wins truthful-identity registration from engine IDs.

        The projection registry maps ``shard_key`` to the STABLE
        ``(instrument_public_id, mode, wallet_public_id)`` triple taken
        from the engine's own resolved identifiers — never
        reconstructed from native-symbol spellings or wallet-short
        parsing, which a symbol rename or a cold wallet cache would
        corrupt. Engines missing any component (partial test stubs,
        specs without a resolved public id) are skipped silently here;
        the projection path warns when an unregistered shard
        checkpoints. A conflicting re-registration keeps the ORIGINAL
        identity and FAILS the whole projection certification: two
        identities claiming one shard string means fills and
        checkpoints for that string can no longer be attributed
        truthfully (suffix twins, instrument renames).

        Args:
            engine: Engine being indexed for fill dispatch.
        """
        shard_key = getattr(engine, "_shard_key", None)
        mode = getattr(engine, "mode", None)
        wallet_public_id = getattr(engine, "wallet_public_id", None)
        instrument = getattr(engine, "instrument", None)
        specs = getattr(engine, "instrument_specs", None)
        spec = (
            specs.get(instrument, {})
            if isinstance(specs, dict) and isinstance(instrument, str)
            else {}
        )
        instrument_public_id = spec.get("public_id") if isinstance(spec, dict) else None
        if not (
            isinstance(shard_key, str)
            and shard_key
            and isinstance(mode, str)
            and mode
            and isinstance(wallet_public_id, str)
            and wallet_public_id
            and isinstance(instrument_public_id, str)
            and instrument_public_id
        ):
            return
        identity = (instrument_public_id, mode, wallet_public_id)
        existing = self._projection_identities.setdefault(shard_key, identity)
        if existing != identity:
            logger.error(
                f"TraderCoordinator: conflicting projection identity for {shard_key}: "
                f"kept {existing}, refused {identity} — two identities claiming one "
                f"shard string (suffix twins or an instrument rename) cannot both be "
                f"truth; failing the whole projection certification"
            )
            self._recovery_certification_failed = True

    def _on_engine_pending_coid_change(
        self,
        engine: TradingEngineService,
        old: str | None,
        new: str | None,
    ) -> None:
        """Listener invoked by ``TradingEngineService.pending_client_order_id`` setter."""
        if old is not None and self._engines_by_pending_coid.get(old) is engine:
            del self._engines_by_pending_coid[old]
        if new is not None:
            self._engines_by_pending_coid[new] = engine

    def _restore_engine_from_shard(
        self,
        engine: TradingEngineService,
        shard_key: str,
        instrument: str,
    ) -> None:
        """Restore TradingEngineService from the post-delta TradeService shard.

        Reads the current in-memory shard state (which already reflects
        checkpoint + delta replay) and copies it into the engine. This
        ensures engine, portfolio, and TradeService are all in sync. A flat
        rebuilt shard zeroes quantity and average price so a reused engine
        (R9 gap rebuild that corrects a position to flat) cannot book a
        later live fill from a stale quantity/average price, while still
        preserving cumulative realized P&L and unpriced-fee evidence whenever
        either is non-empty.

        Args:
            engine: Freshly created engine to restore.
            shard_key: Shard key to read from TradeService.
            instrument: Instrument symbol for portfolio position key.
        """
        shard = self.trade_service._shards[shard_key]
        engine.position_qty = shard.position.position_qty
        engine.pool_spot_financing = shard.pool_spot_financing
        engine.cash_fill_log = shard.cash_fill_log
        engine.entry_price = shard.position.entry_price
        engine.peak_equity = shard.peak_equity
        engine.seen_exec_ids = OrderedDict.fromkeys(shard.seen_exec_ids)
        engine.seen_exec_fingerprints = dict(shard.seen_exec_fingerprints)
        engine.portfolio.cash = shard.cash
        engine.portfolio.turnover = shard.turnover
        if (
            not math.isclose(shard.position.position_qty, 0.0, abs_tol=0.0)
            and shard.position.entry_price is not None
        ):
            engine.portfolio.positions[instrument] = PositionStateModel(
                quantity=shard.position.position_qty,
                average_price=shard.position.entry_price,
                realized_pnl=shard.position.realized_pnl,
                fee_accounting_incomplete=shard.position.fee_accounting_incomplete,
                unpriced_fees=dict(shard.position.unpriced_fees),
            )
        elif (
            not math.isclose(shard.position.realized_pnl, 0.0, abs_tol=0.0)
            or shard.position.fee_accounting_incomplete
        ):
            engine.portfolio.positions[instrument] = PositionStateModel(
                quantity=0.0,
                average_price=0.0,
                realized_pnl=shard.position.realized_pnl,
                fee_accounting_incomplete=shard.position.fee_accounting_incomplete,
                unpriced_fees=dict(shard.position.unpriced_fees),
            )
        else:
            engine.portfolio.positions.pop(instrument, None)

    async def _recover_from_executions(
        self, now: datetime, checkpoint_recovered: set[str] | None = None
    ) -> list[ExecutionRow]:
        """Shadow-replay DB executions through TradeService to rebuild state.

        Mirrors the checkpoint path's delta-replay contract: each execution
        row is wrapped in a synthetic VenueEventRow and dispatched via
        ``self.trade_service.apply_venue_event``. After the loop the engine
        is slaved to the rebuilt TradeService shard via
        ``self._restore_engine_from_shard`` so engine, portfolio, and
        TradeService stay in sync — previously this path bypassed
        TradeService and left its projection flat, creating a latent
        ``old_qty == 0`` hazard in the first live fill on a non-flat shard.
        Skips engine_keys already recovered from checkpoints.

        Args:
            now: Legacy recovery instant retained for direct-call compatibility.
            checkpoint_recovered: Engine keys already restored from checkpoints.

        Returns:
            All recovered execution rows.
        """
        del now, checkpoint_recovered
        executions = await self._load_execution_recovery_rows()
        if not executions:
            return []
        durable_by_cid = await self._load_execution_recovery_lineage(executions)
        grouped = self._group_execution_recovery_rows(executions, durable_by_cid)
        await self._recover_execution_groups(*grouped)
        return executions

    async def _load_execution_recovery_rows(
        self,
    ) -> list[ExecutionRow]:
        """Load execution rows, failing certification when the query fails."""
        try:
            executions = await self.repository.get_executions_for_recovery(as_of=None)
        except Exception as e:
            if isinstance(
                e, OSError | DBAPIError
            ) and self.repository._is_transient_db_connection_error(e):
                raise
            logger.error(f"ZMQTrader: Failed to query executions for recovery: {e}")
            self._recovery_certification_failed = True
            return []
        if not executions:
            logger.info("ZMQTrader: No executions to recover")
        return executions

    async def _load_execution_recovery_lineage(
        self,
        executions: list[ExecutionRow],
    ) -> dict[str, tuple[str, str]]:
        """Load unambiguous durable fill lineage for execution recovery."""
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return {}
        try:
            lineage_result = await repository.get_fill_shard_keys_by_client_order_ids(
                [row["client_order_id"] for row in executions if row["client_order_id"]]
            )
        except Exception:
            logger.warning(
                "ZMQTrader: durable fill-lineage lookup failed; execution replay "
                "falls back to reconstructed shard keys (paper stays uncertified)"
            )
            return {}
        valid_shape = (
            isinstance(lineage_result, tuple)
            and len(lineage_result) == 2
            and isinstance(lineage_result[0], dict)
        )
        if not valid_shape:
            return {}
        durable_by_cid, ambiguous_cids = lineage_result
        if ambiguous_cids:
            logger.warning(
                f"ZMQTrader: {len(ambiguous_cids)} client order ids carry "
                f"CONTRADICTORY durable fill lineage — failing the whole "
                f"projection certification (contradictory append-only "
                f"evidence must never certify)"
            )
            self._recovery_certification_failed = True
        return durable_by_cid

    async def _recover_execution_groups(
        self,
        fills_by_shard: dict[str, list[ExecutionRow]],
        wallet_for_shard: dict[str, str],
        operator_for_shard: dict[str, str],
        lineage_for_shard: dict[str, tuple[str, str | None, bool]],
    ) -> None:
        """Replay every execution bucket not already restored from a checkpoint."""
        for shard_key, fills in fills_by_shard.items():
            engine_key, strategy_tag, durable_lineage = lineage_for_shard[shard_key]
            bucket_wallet = wallet_for_shard.get(shard_key, "")
            if self._checkpoint_execution_replay_should_skip(
                shard_key,
                bucket_wallet,
            ):
                continue
            await self._recover_execution_group(
                engine_key=engine_key,
                fills=fills,
                wallet_public_id=bucket_wallet,
                operator_public_id=operator_for_shard.get(shard_key, ""),
                strategy_tag=strategy_tag,
                durable_lineage=durable_lineage,
                expected_shard_key=shard_key,
            )

    def _checkpoint_execution_replay_should_skip(
        self,
        shard_key: str,
        bucket_wallet: str,
    ) -> bool:
        """Skip checkpoint-backed buckets while detecting suffix-twin contradictions."""
        if shard_key not in self._checkpoint_recovered_shard_keys:
            return False
        checkpoint_wallet = self._checkpoint_recovered_shard_wallets.get(shard_key, "")
        if checkpoint_wallet and bucket_wallet and checkpoint_wallet != bucket_wallet:
            logger.warning(
                f"ZMQTrader: shard {shard_key} was checkpoint-recovered for "
                f"wallet {checkpoint_wallet} but execution lineage belongs to "
                f"{bucket_wallet} (suffix-twin collision on the shard string) "
                f"— failing the whole projection certification"
            )
            self._recovery_certification_failed = True
        logger.debug(f"ZMQTrader: Skipping full replay for {shard_key} (checkpoint)")
        return True

    def _group_execution_recovery_rows(
        self,
        executions: list[ExecutionRow],
        durable_by_cid: dict[str, tuple[str, str]],
    ) -> tuple[
        dict[str, list[ExecutionRow]],
        dict[str, str],
        dict[str, str],
        dict[str, tuple[str, str | None, bool]],
    ]:
        """Group execution rows into EXACT-shard recovery buckets.

        Buckets key on the exact shard key — the lossy engine key is
        NOT injective (a strategy tag spelled "paper" or "live" would
        collide with mode-labelled buckets and coalesce different
        shards' fills into one falsely-certified aggregate). Rows whose
        fills carry a durable ``venue_events`` shard key group under
        THAT lineage; rows without one keep the historical untagged
        live reconstruction. A bucket's durable flag is the AND over
        its rows.

        Args:
            executions: Recovery execution rows.
            durable_by_cid: Durable client-order-id → shard-key map.

        Returns:
            Tuple of (fills by shard key, wallet by shard, operator by
            shard, lineage by shard as (engine_key, strategy_tag,
            durable)).
        """
        fills_by_shard: dict[str, list[ExecutionRow]] = {}
        wallet_for_shard: dict[str, str] = {}
        operator_for_shard: dict[str, str] = {}
        lineage_for_shard: dict[str, tuple[str, str | None, bool]] = {}
        for execution in executions:
            durable_pair = durable_by_cid.get(execution["client_order_id"] or "")
            execution_group = self._classify_execution_recovery_row(execution, durable_pair)
            if execution_group is None:
                continue
            engine_key, wallet_public_id, operator_public_id, lineage = execution_group
            shard_key, strategy_tag, durable = lineage
            fills_by_shard.setdefault(shard_key, []).append(execution)
            bucket_wallet = wallet_for_shard.setdefault(shard_key, wallet_public_id)
            if bucket_wallet != wallet_public_id:
                logger.warning(
                    f"ZMQTrader: shard {shard_key} carries fills from DIFFERENT full "
                    f"wallets ({bucket_wallet} vs {wallet_public_id}) — a wallet-suffix "
                    f"collision must never certify; failing the whole certification"
                )
                self._recovery_certification_failed = True
            existing = lineage_for_shard.get(shard_key)
            if existing is None:
                lineage_for_shard[shard_key] = (engine_key, strategy_tag, durable)
            else:
                lineage_for_shard[shard_key] = (
                    existing[0],
                    existing[1],
                    existing[2] and durable,
                )
            if operator_public_id and shard_key not in operator_for_shard:
                operator_for_shard[shard_key] = operator_public_id
        return fills_by_shard, wallet_for_shard, operator_for_shard, lineage_for_shard

    def _classify_execution_recovery_row(
        self,
        execution: ExecutionRow,
        durable_lineage_pair: tuple[str, str] | None = None,
    ) -> tuple[str, str, str, tuple[str, str | None, bool]] | None:
        """Classify one execution row into its recovery bucket.

        A durable shard key (from the row's ``fill_observed`` venue
        events) wins over reconstruction whenever it parses and agrees
        with the row's instrument and exchange — carrying the true mode
        and strategy tag so tagged paper shards replay into their real
        identity. Anything else falls back to the historical
        reconstruction (untagged, live) and stays certification-
        ineligible for paper.

        Args:
            execution: Recovery execution row.
            durable_lineage_pair: The row's durable (shard key, full
                wallet public id) lineage, if resolved.

        Returns:
            Tuple of (engine_key, wallet_public_id, operator_public_id,
            (shard_key, strategy_tag, durable)) or None when skipped.
        """
        partitioned = self._ownership is not None and self._ownership.instance_count > 1
        if partitioned and execution["exchange"] == ExchangeEnum.PAPER:
            logger.debug(
                "ZMQTrader: skipping paper execution recovery under N>1 "
                "(paper aggregation is single-instance): instrument={}",
                execution["instrument"],
            )
            return None
        wallet_public_id = execution.get("wallet_public_id") or ""
        lineage = self._resolve_execution_recovery_lineage(
            execution,
            durable_lineage_pair,
            wallet_public_id,
        )
        if lineage is None:
            return None
        recovery_shard_key, strategy_tag, durable_lineage = lineage
        if self._ownership is not None and not self._ownership.owns(recovery_shard_key):
            logger.debug(
                "ZMQTrader: skipping execution for foreign shard {} (owner {}/{})",
                recovery_shard_key,
                self._ownership.instance_id,
                self._ownership.instance_count,
            )
            return None
        parsed_key = self._parse_shard_key(recovery_shard_key)
        mode_str = parsed_key[2] if parsed_key is not None else "live"
        engine_key = self._build_engine_key(
            execution["instrument"],
            execution["exchange"],
            strategy_tag if strategy_tag else mode_str,
            wallet_public_id,
        )
        operator_public_id = execution.get("operator_public_id") or ""
        return (
            engine_key,
            wallet_public_id,
            operator_public_id,
            (recovery_shard_key, strategy_tag, durable_lineage),
        )

    def _resolve_execution_recovery_lineage(
        self,
        execution: ExecutionRow,
        durable_lineage_pair: tuple[str, str] | None,
        wallet_public_id: str,
    ) -> tuple[str, str | None, bool] | None:
        """Resolve one execution's exact shard or reject contradictory lineage."""
        if durable_lineage_pair is None:
            shard_key = compute_shard_key(
                instrument=execution["instrument"],
                exchange=cast(OrderExchange, execution["exchange"]),
                mode=ExecutionModeEnum.LIVE,
                wallet_public_id=wallet_public_id,
                strategy_tag=None,
            )
            return shard_key, None, False
        durable_shard_key, durable_wallet = durable_lineage_pair
        parsed = self._parse_shard_key(durable_shard_key)
        if parsed is not None:
            wallet_agrees = bool(durable_wallet) and durable_wallet == wallet_public_id
            mode_agrees = (parsed[2] == "paper") == (str(execution["exchange"]) == "paper")
            identity_agrees = parsed[1] == execution["instrument"] and parsed[0] == str(
                execution["exchange"]
            )
            if wallet_agrees and mode_agrees and identity_agrees:
                return durable_shard_key, parsed[4], True
        logger.warning(
            f"ZMQTrader: durable fill lineage {durable_shard_key} (wallet "
            f"{durable_wallet or '?'}) CONTRADICTS the execution row "
            f"({execution['instrument']} on {execution['exchange']}, wallet "
            f"{wallet_public_id or '?'}) — failing the whole projection "
            f"certification and skipping the row"
        )
        self._recovery_certification_failed = True
        return None

    async def _recover_execution_group(
        self,
        *,
        engine_key: str,
        fills: list[ExecutionRow],
        wallet_public_id: str,
        operator_public_id: str,
        strategy_tag: str | None = None,
        durable_lineage: bool = False,
        expected_shard_key: str | None = None,
    ) -> None:
        """Replay one grouped execution bucket into TradeService and engine state.

        Args:
            engine_key: Recovery bucket key.
            fills: Execution rows of the bucket, id-ordered.
            wallet_public_id: Owning wallet.
            operator_public_id: Owning operator, if any.
            strategy_tag: Durable strategy tag when the bucket carries
                venue-event lineage.
            durable_lineage: Whether the shard key came from durable
                venue events (certification-eligible for any mode)
                rather than reconstruction (live-only eligible).
            expected_shard_key: The durable shard key the recreated
                engine MUST reproduce; a mismatch records a
                certification failure instead of trusting a divergent
                identity.
        """
        engine = await self._execution_recovery_engine(
            fills,
            wallet_public_id,
            operator_public_id,
            strategy_tag,
        )
        if engine is None:
            return
        shard_key = engine._shard_key
        replay_anchor = self._execution_recovery_anchor(fills)
        if not await self._execution_recovery_shard_matches(
            engine,
            expected_shard_key,
            wallet_public_id,
            fills[0],
            anchor=replay_anchor,
        ):
            return
        replay_events = await self._sound_execution_replay_events(
            engine,
            fills,
            wallet_public_id,
        )
        if replay_events is None or await self._has_conflicting_symbol_lineage(
            engine, self._execution_recovery_anchors(fills)
        ):
            return
        for event in replay_events:
            self.trade_service.apply_venue_event(event)
        self._restore_engine_from_shard(engine, shard_key, engine.instrument)
        self._register_recovered_engine(engine_key, engine)
        await self._advance_execution_replay_watermark(shard_key, fills)
        if not self._execution_replay_lineage_is_certifiable(
            engine,
            shard_key,
            durable_lineage,
        ):
            logger.warning(
                f"ZMQTrader: {shard_key} recovered from executions carries "
                f"reconstructed paper lineage (no durable venue-event shard key); "
                f"leaving UNCERTIFIED for the position projection"
            )
            return
        await self._certify_execution_replay(
            engine,
            shard_key,
            wallet_public_id,
            replay_anchor,
        )
        logger.info(
            f"ZMQTrader: Recovered {engine_key} via full-replay shadow: "
            f"pos={engine.position_qty:.6f}, "
            f"entry={engine.entry_price}, "
            f"fills={len(fills)}"
        )

    async def _execution_recovery_engine(
        self,
        fills: list[ExecutionRow],
        wallet_public_id: str,
        operator_public_id: str,
        strategy_tag: str | None,
    ) -> TradingEngineService | None:
        """Create the engine selected by an execution recovery bucket."""
        return await self._create_engine_for_recovery(
            fills[0]["instrument"],
            fills[0]["exchange"],
            strategy_tag=strategy_tag,
            wallet_public_id=wallet_public_id,
            operator_public_id=operator_public_id,
        )

    @staticmethod
    def _execution_recovery_anchors(fills: Sequence[ExecutionRow]) -> tuple[datetime, ...]:
        """Return sorted unique execution timestamps (falling back to receipt time)."""
        return tuple(
            sorted(
                {
                    anchor
                    for fill_row in fills
                    if (anchor := fill_row.get("executed_at") or fill_row.get("timestamp"))
                    is not None
                }
            )
        )

    @classmethod
    def _execution_recovery_anchor(cls, fills: Sequence[ExecutionRow]) -> datetime | None:
        """Return the earliest execution timestamp (falling back to receipt time)."""
        anchors = cls._execution_recovery_anchors(fills)
        return anchors[0] if anchors else None

    async def _execution_recovery_shard_matches(
        self,
        engine: TradingEngineService,
        expected_shard_key: str | None,
        wallet_public_id: str,
        first_fill: ExecutionRow,
        *,
        anchor: datetime | None = None,
    ) -> bool:
        """Reject a recreated engine that diverges from durable bucket lineage."""
        shard_key = engine._shard_key
        if expected_shard_key is None or shard_key == expected_shard_key:
            return True
        logger.warning(
            f"ZMQTrader: recreated engine shard {shard_key} diverges from its "
            f"bucket lineage {expected_shard_key} — recording BOTH identities as "
            f"failed and skipping the replay (a divergent shard must never "
            f"certify as truth)"
        )
        failure_anchor = (
            anchor
            if anchor is not None
            else first_fill.get("executed_at") or first_fill.get("timestamp")
        )
        await self._record_recovery_shard_failure(
            expected_shard_key,
            durable_wallet_public_id=wallet_public_id or None,
            anchor=failure_anchor,
        )
        await self._record_recovery_shard_failure(
            shard_key,
            durable_wallet_public_id=wallet_public_id or None,
            anchor=failure_anchor,
        )
        return False

    async def _sound_execution_replay_events(
        self,
        engine: TradingEngineService,
        fills: list[ExecutionRow],
        wallet_public_id: str,
    ) -> list[VenueEventRow] | None:
        """Build replay events and quarantine malformed execution economics."""
        shard_key = engine._shard_key
        shard = self.trade_service._get_or_create_shard(shard_key)
        start_id = shard.last_venue_event_id + 1
        replay_events = [
            self._build_replay_venue_event(engine, fill_row, synthetic_id=start_id + offset)
            for offset, fill_row in enumerate(fills)
        ]
        replay_anchors = self._execution_recovery_anchors(fills)
        replay_anchor = replay_anchors[0] if replay_anchors else None
        await self._enrich_futures_multipliers(self._unreviewed_fill_events(replay_events))
        if self._fill_events_sound(self._unreviewed_fill_events(replay_events)):
            replay_events = self._bookable_recovery_events(replay_events)
            try:
                await self._resolve_contract_fill_units(replay_events)
            except ValueError as exc:
                logger.warning(
                    "ZMQTrader: {} execution-replay missing historical contract terms ({}) — "
                    "holding shard for reconciliation",
                    shard_key,
                    exc,
                )
                await self._record_recovery_shard_failure(
                    shard_key,
                    durable_wallet_public_id=wallet_public_id or None,
                    anchor=replay_anchor,
                    candidate_anchors=replay_anchors,
                )
                return None
            await self._resolve_spot_fill_financing(replay_events)
            await self._restore_cash_fill_times(shard_key, replay_events)
            if (
                await self._project_fills_or_quarantine(
                    shard_key,
                    replay_events,
                    wallet_public_id=wallet_public_id or None,
                    anchor=replay_anchor,
                    candidate_anchors=replay_anchors,
                )
                is None
            ):
                return None
            return replay_events
        logger.warning(
            f"ZMQTrader: {shard_key} execution-replay bucket carries malformed or "
            f"identity-conflicting fill payloads (non-finite/non-positive size or "
            f"price, or a side outside buy/sell) — refusing to fold and leaving "
            f"the identity UNCERTIFIED (execution rows fold directly into position "
            f"and turnover, so a poisoned row must never reach a trust grant)"
        )
        await self._record_recovery_shard_failure(
            shard_key,
            durable_wallet_public_id=wallet_public_id or None,
            anchor=replay_anchor,
            candidate_anchors=replay_anchors,
        )
        return None

    async def _restore_cash_fill_times(
        self, shard_key: str, replay_events: list[VenueEventRow]
    ) -> None:
        """Take the time of rebuilt cash fills from their durable venue events.

        An execution row doesn't tell whether its time dates the whole fill, and
        may hold the time it was stored. A fill whose durable events are missing
        or disagree gets an open time range, so the shard is held if the order matters.
        """
        repository = self.repository
        cash = [event for event in replay_events if event.get("spot_financing") == "spot"]
        if not cash or not isinstance(repository, SQLAlchemyRepository):
            return
        proofs: defaultdict[tuple[str | None, str], dict[FillWindow, VenueEventRow]] = defaultdict(
            dict
        )
        for row in await repository.get_venue_events_after(shard_key, 0):
            if row["event_type"] != "fill_observed":
                continue
            ids = (row["exec_id"], row["trade_id"])
            window = fill_window(
                row["client_order_id"], ids, row.get("payload_json"), row["venue_timestamp"]
            )
            for alias in filter(None, ids):
                proofs[row["client_order_id"], alias].setdefault(window, row)
        for event in cash:
            found: dict[FillWindow, VenueEventRow] = {}
            for alias in filter(None, (event["exec_id"], event["trade_id"])):
                found.update(proofs.get((event["client_order_id"], alias), {}))
            durable = next(iter(found.values())) if len(found) == 1 else None
            if durable is None or durable["venue_timestamp"] is None:
                event["payload_json"] = UNKNOWN_FILL_TIME_PAYLOAD
                continue
            event["venue_timestamp"] = durable["venue_timestamp"]
            event["payload_json"] = durable.get("payload_json")

    async def _advance_execution_replay_watermark(
        self,
        shard_key: str,
        fills: list[ExecutionRow],
    ) -> None:
        """Advance the durable consumed-event watermark across one replay bucket."""
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return
        matched_watermark = 0
        for fill_row in fills:
            try:
                resolved_id = await repository.get_consumed_fill_venue_event_id(
                    shard_key=shard_key,
                    client_order_id=fill_row["client_order_id"],
                    exec_id=fill_row.get("exec_id"),
                    cum_fill_size=fill_row["size"],
                    trade_id=fill_row["trade_id"],
                )
            except Exception:
                resolved_id = None
            if isinstance(resolved_id, int) and resolved_id > matched_watermark:
                matched_watermark = resolved_id
        if matched_watermark:
            self._consumed_venue_event_watermarks[shard_key] = matched_watermark

    def _execution_replay_lineage_is_certifiable(
        self,
        engine: TradingEngineService,
        shard_key: str,
        durable_lineage: bool,
    ) -> bool:
        """Return whether replay lineage is durable or exact live reconstruction."""
        parsed_lineage = self._parse_shard_key(shard_key)
        reconstructed_live = (
            parsed_lineage is not None
            and parsed_lineage[2] == "live"
            and str(engine.exchange) != "paper"
        )
        return durable_lineage or reconstructed_live

    async def _certify_execution_replay(
        self,
        engine: TradingEngineService,
        shard_key: str,
        wallet_public_id: str,
        anchor: datetime | None,
    ) -> None:
        """Grant trust only when replay omitted no durable accrual state."""
        repository = self.repository
        identity = self._projection_identities.get(shard_key)
        instrument_public_id = identity[0] if identity is not None else None
        try:
            shard_has_accruals = (
                not isinstance(repository, SQLAlchemyRepository)
                or instrument_public_id is not None
                and (
                    anchor is None
                    or await repository.shard_has_any_accruals(
                        wallet_public_id, instrument_public_id, str(engine.mode), anchor
                    )
                )
            )
        except Exception:
            shard_has_accruals = True
        if shard_has_accruals:
            logger.warning(
                f"ZMQTrader: {shard_key} recovered from executions but carries funding "
                f"accruals the replay cannot reconstruct; leaving UNCERTIFIED for the "
                f"position projection"
            )
        elif identity is not None:
            self._trusted_recovery_shards.add(shard_key)
        else:
            await self._record_recovery_shard_failure(
                shard_key,
                durable_wallet_public_id=wallet_public_id or None,
                anchor=anchor,
            )

    def _build_replay_venue_event(
        self,
        engine: TradingEngineService,
        fill_row: ExecutionRow,
        *,
        synthetic_id: int,
    ) -> VenueEventRow:
        """Build a synthetic VenueEventRow for a single execution row.

        Used by ``_recover_from_executions`` to dispatch historical
        executions through ``TradeService.apply_venue_event``. The
        ``synthetic_id`` must be strictly monotonic within the replay
        loop and bootstrapped from ``shard.last_venue_event_id + 1`` so
        the stored watermark never collides with real ``venue_events.id``
        writes that land after recovery.

        Dedup fidelity is preserved via BOTH venue identifiers: the
        recovery ``ExecutionRow`` carries ``exec_id`` and ``trade_id``
        (some venues populate only one of them), and ``_dedup_fill``
        keys on whichever exists — matching the live fill path so a
        checkpoint delta replay after an execution replay never
        re-applies the same fill under a different key.

        Args:
            engine: Engine whose shard_key owns this event.
            fill_row: Execution row loaded from the DB.
            synthetic_id: Per-shard monotonic counter assigned by the
                caller.

        Returns:
            A VenueEventRow suitable for ``apply_venue_event``.
        """
        return {
            "id": synthetic_id,
            "public_id": "",
            "timestamp": fill_row["timestamp"],
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("full_replay"),
            "event_type": "fill_observed",
            "shard_key": engine._shard_key,
            "command_public_id": None,
            "exchange": fill_row["exchange"],
            "instrument": fill_row["instrument"],
            "mode": str(engine.mode),
            "exchange_order_id": fill_row["exchange_order_id"],
            "client_order_id": fill_row["client_order_id"],
            "venue_client_id": None,
            "side": fill_row["side"],
            "status": fill_row["status"],
            "fill_price": fill_row["price"],
            "fill_size": fill_row["size"],
            "cum_fill_size": None,
            "fee": fill_row["fee"],
            "fee_asset": fill_row["fee_asset"],
            "exec_id": fill_row.get("exec_id"),
            "trade_id": fill_row["trade_id"],
            "error": None,
            "venue_timestamp": fill_row["executed_at"],
            "received_at": fill_row["timestamp"],
            "wallet_public_id": fill_row.get("wallet_public_id") or "",
        }

    async def _recover_active_orders(self, now: datetime) -> None:
        """Process active orders across all exchanges.

        Resolves each order's durable ``trade_commands`` lineage FIRST so
        recovery rebuilds the EXACT dispatched shard (mode and strategy
        tag included) instead of minting an untagged live phantom whose
        pending-CID route would steal the order's future fills from the
        true tagged shard.
        """
        active_orders = await self._load_active_orders_for_recovery(now)
        self._active_live_orders = active_orders
        if not active_orders:
            return
        durable_by_cid, ambiguous_cids = await self._load_active_order_lineage(active_orders)
        lifecycle_by_cid: dict[str, list[VenueEventRow]] = defaultdict(list)
        if isinstance(self.repository, SQLAlchemyRepository):
            live_cids = [
                order["client_order_id"] for order in active_orders if order["exchange"] != "paper"
            ]
            for event in await self.repository.get_order_lifecycle_events(live_cids):
                lifecycle_by_cid[event["client_order_id"] or ""].append(event)
        for db_order in active_orders:
            client_order_id = db_order["client_order_id"]
            await self._recover_active_order_row(
                db_order,
                durable_by_cid.get(client_order_id),
                client_order_id in ambiguous_cids,
            )
            if events := lifecycle_by_cid.get(client_order_id):
                self._restore_terminal_fill_hold(db_order, events)

    def _restore_terminal_fill_hold(self, order: OrderRow, events: list[VenueEventRow]) -> None:
        """Restore the order's booked quantity, then any hold its terminal still needs.

        The quantity is restored for a working order too. Its later cancel
        reports the fills from before the restart, and they must not look
        unbooked. A restarted executor rebuilds its monotonic deadline from
        scratch. Give an outstanding gap the same full window on recovery,
        independent of when the original terminal was recorded.
        """
        client_id = order["client_order_id"]
        engine = self._find_engine_by_pending_client_order_id(client_id)
        if engine is None:
            return
        scoped = scoped_order_events(order, events, engine._shard_key, engine.wallet_public_id)
        engine.booked_by_order[client_id] = max(
            engine.booked_by_order.get(client_id, Decimal(0)),
            self._recovered_order_booked_quantity(engine, scoped),
        )
        terminal = highest_terminal(scoped)
        if terminal is None:
            return
        self._retire_rearmable_cid(client_id)
        quantity = terminal["cum_fill_size"]
        if not is_positive_finite(quantity) or not engine.hold_terminal_fill(client_id, quantity):
            engine.clear_pending_intent(client_id)
            self._retire_weak_order_route(client_id, quantity or 0.0)

    @staticmethod
    def _recovered_order_booked_quantity(
        engine: TradingEngineService, events: list[VenueEventRow]
    ) -> Decimal:
        """Sum scoped, deduplicated venue deltas whose aliases survived engine replay."""
        booked = Decimal(0)
        counted: set[str] = set()
        for event in events:
            quantity = event["fill_size"]
            if event["event_type"] != "fill_observed" or not is_positive_finite(quantity):
                continue
            aliases = set(fill_aliases(event))
            if not counted.intersection(aliases) and aliases.intersection(engine.seen_exec_ids):
                booked += Decimal(str(quantity))
            counted.update(aliases)
        return booked

    async def _load_active_order_lineage(
        self, active_orders: list[OrderRow]
    ) -> tuple[dict[str, tuple[str, str]], set[str]]:
        """Resolve durable command lineage for the active orders being recovered.

        Mirrors the execution-replay lineage lookup: the result is guarded
        against non-tuple shapes (plain AsyncMock repositories in tests) and
        contradictory lineage fails the whole projection certification —
        contradictory durable evidence must never certify. A failed lookup
        returns empty lineage; paper-mode orders then quarantine in
        :meth:`_classify_active_order_recovery_row` because an unresolved
        paper lineage must never install a reconstructed pending route.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return {}, set()
        try:
            lineage_result = await self.repository.get_command_shard_keys_by_client_order_ids(
                [row["client_order_id"] for row in active_orders if row["client_order_id"]]
            )
        except Exception:
            lineage_result = None
            logger.warning(
                "ZMQTrader: durable command-lineage lookup failed; paper active "
                "orders will quarantine (an unresolved paper lineage must not "
                "install a reconstructed pending route)"
            )
        if (
            isinstance(lineage_result, tuple)
            and len(lineage_result) == 2
            and isinstance(lineage_result[0], dict)
        ):
            durable_by_cid, ambiguous_cids = lineage_result
            if ambiguous_cids:
                logger.warning(
                    f"ZMQTrader: {len(ambiguous_cids)} active-order client order ids "
                    f"carry CONTRADICTORY durable command lineage — failing the whole "
                    f"projection certification (contradictory durable evidence must "
                    f"never certify)"
                )
                self._recovery_certification_failed = True
            return durable_by_cid, set(ambiguous_cids)
        return {}, set()

    async def _load_active_orders_for_recovery(self, now: datetime) -> list[OrderRow]:
        """Load active orders across all supported exchanges.

        Issues a single ``get_active_orders_for_recovery`` call with
        ``exchange=None``; the repository then returns rows for every
        exchange in one round-trip. An earlier implementation
        looped over each :class:`OrderExchange` value and paid one
        request per exchange. A FAILED query quarantines the whole
        projection certification: an undiscovered in-flight order means
        its future fills would route by scope guesswork, so certifying
        anything while blind to open orders would be false
        certification. An honestly empty result is not a failure.
        """
        try:
            return await self.repository.get_active_orders_for_recovery(
                exchange=None,
                as_of=now,
            )
        except Exception as e:
            if isinstance(
                e, OSError | DBAPIError
            ) and self.repository._is_transient_db_connection_error(e):
                raise
            logger.error(
                f"ZMQTrader: Failed to query active orders: {e} — failing the "
                f"whole projection certification (an undiscovered in-flight "
                f"order must not certify by omission)"
            )
            self._recovery_certification_failed = True
            return []

    async def _recover_active_order_row(
        self,
        db_order: OrderRow,
        durable_lineage_pair: tuple[str, str] | None = None,
        lineage_ambiguous: bool = False,
    ) -> None:
        """Recover one active order row into engine state.

        Args:
            db_order: Active order row loaded from the DB.
            durable_lineage_pair: The order's durable (shard key, full
                wallet public id) command lineage, if resolved.
            lineage_ambiguous: True when the order's command rows carry
                contradictory lineage — the row is skipped fail-closed
                (the global certification flag is already set by the
                lookup).
        """
        active_order_group = await self._classify_active_order_recovery_row(
            db_order, durable_lineage_pair, lineage_ambiguous
        )
        if active_order_group is None:
            return
        engine_key, wallet_public_id, operator_public_id, expected_shard_key, strategy_tag = (
            active_order_group
        )
        engine = await self._get_or_create_active_order_engine(
            engine_key=engine_key,
            db_order=db_order,
            wallet_public_id=wallet_public_id,
            operator_public_id=operator_public_id,
            strategy_tag=strategy_tag,
        )
        if engine is None:
            return
        if engine._shard_key != expected_shard_key:
            logger.warning(
                f"ZMQTrader: recovered active-order engine shard {engine._shard_key} "
                f"diverges from its durable lineage {expected_shard_key} — recording "
                f"BOTH identities as failed and refusing the pending route (a "
                f"divergent shard must never certify as truth)"
            )
            await self._record_recovery_shard_failure(
                expected_shard_key,
                durable_wallet_public_id=wallet_public_id or None,
                anchor=db_order.get("created_at"),
            )
            await self._record_recovery_shard_failure(
                engine._shard_key,
                durable_wallet_public_id=wallet_public_id or None,
                anchor=db_order.get("created_at"),
            )
            return
        self._sync_active_order_operator(engine_key, engine, db_order, operator_public_id)
        client_order_id = db_order["client_order_id"]
        if not self._mark_order_in_flight(engine, client_order_id):
            return
        logger.info(
            f"ZMQTrader: Recovered in-flight order "
            f"{client_order_id} for {engine_key} "
            f"with fresh timeout window"
        )

    async def _classify_active_order_recovery_row(
        self,
        db_order: OrderRow,
        durable_lineage_pair: tuple[str, str] | None = None,
        lineage_ambiguous: bool = False,
    ) -> tuple[str, str, str, str, str | None] | None:
        """Classify one active order row into its recovery identity.

        A durable command shard key wins over reconstruction whenever it
        parses and agrees with the row's instrument, exchange, mode, and
        full wallet — carrying the true mode and strategy tag so a tagged
        paper order recovers into its real shard instead of an untagged
        live phantom. A disagreement is a contradiction and fails the
        whole projection certification. Without durable lineage only a
        live-mode row may fall back to reconstruction (a live shard key
        has no tag, so the reconstruction is exact by construction); a
        paper-mode row quarantines its CANONICAL identity via
        :meth:`_record_recovery_shard_failure` — installing a
        reconstructed pending route would steal the order's future fills
        from the true shard, but a missing lineage is absence of
        evidence scoped to one (instrument, mode, wallet) identity, not
        node-wide corruption (the recorder itself escalates to the
        global flag only when the identity cannot be attributed).

        Returns:
            Tuple of (engine_key, wallet_public_id, operator_public_id,
            recovery_shard_key, strategy_tag) or None when skipped.
        """
        context = self._active_order_recovery_context(db_order, lineage_ambiguous)
        if context is None:
            return None
        lineage = self._resolve_active_order_recovery_lineage(
            context,
            durable_lineage_pair,
        )
        if lineage is None:
            return None
        recovery_shard_key, strategy_tag = lineage
        if recovery_shard_key is None:
            recovery_shard_key = await self._fallback_active_order_recovery_shard(
                db_order,
                context,
            )
        if recovery_shard_key is None:
            return None
        if self._ownership is not None and not self._ownership.owns(recovery_shard_key):
            logger.debug(
                "ZMQTrader: skipping active order for foreign shard {} (owner {}/{})",
                recovery_shard_key,
                self._ownership.instance_id,
                self._ownership.instance_count,
            )
            return None
        operator_public_id = db_order.get("operator_public_id") or ""
        engine_key = self._build_engine_key(
            context.instrument,
            context.exchange,
            strategy_tag if strategy_tag else context.mode,
            context.wallet_public_id,
        )
        return (
            engine_key,
            context.wallet_public_id,
            operator_public_id,
            recovery_shard_key,
            strategy_tag,
        )

    def _active_order_recovery_context(
        self,
        db_order: OrderRow,
        lineage_ambiguous: bool,
    ) -> ActiveOrderRecoveryContext | None:
        """Normalize an active order and reject unsupported recovery contexts."""
        partitioned = self._ownership is not None and self._ownership.instance_count > 1
        instrument = db_order["instrument"]
        exchange_str = db_order["exchange"]
        if partitioned and exchange_str == ExchangeEnum.PAPER:
            logger.debug(
                "ZMQTrader: skipping paper active-order recovery under N>1 "
                "(strategy_tag unavailable): instrument={}, order_public_id={}",
                instrument,
                db_order.get("order_public_id") or "<unknown>",
            )
            return None
        if lineage_ambiguous:
            logger.warning(
                f"ZMQTrader: active order {db_order['client_order_id']} carries "
                f"CONTRADICTORY durable command lineage — skipping its recovery "
                f"(the certification is already failed)"
            )
            return None
        wallet_public_id = db_order.get("wallet_public_id") or ""
        mode_str = str(db_order.get("mode") or "") or (
            "paper" if exchange_str == ExchangeEnum.PAPER else "live"
        )
        return ActiveOrderRecoveryContext(
            instrument,
            exchange_str,
            wallet_public_id,
            mode_str,
        )

    def _resolve_active_order_recovery_lineage(
        self,
        context: ActiveOrderRecoveryContext,
        durable_lineage_pair: tuple[str, str] | None,
    ) -> tuple[str | None, str | None] | None:
        """Resolve exact command lineage or reject contradictory durable evidence."""
        if durable_lineage_pair is None:
            return None, None
        durable_shard_key, durable_wallet = durable_lineage_pair
        parsed = self._parse_shard_key(durable_shard_key)
        wallet_agrees = bool(durable_wallet) and durable_wallet == context.wallet_public_id
        identity_agrees = (
            parsed is not None
            and parsed[0] == str(context.exchange)
            and parsed[1] == context.instrument
            and parsed[2] == context.mode
        )
        if identity_agrees and wallet_agrees and parsed is not None:
            return durable_shard_key, parsed[4]
        logger.warning(
            f"ZMQTrader: durable command lineage {durable_shard_key} (wallet "
            f"{durable_wallet or '?'}) CONTRADICTS the active order row "
            f"({context.instrument} on {context.exchange}, mode {context.mode}, wallet "
            f"{context.wallet_public_id or '?'}) — failing the whole projection "
            f"certification and skipping the row"
        )
        self._recovery_certification_failed = True
        return None

    async def _fallback_active_order_recovery_shard(
        self,
        db_order: OrderRow,
        context: ActiveOrderRecoveryContext,
    ) -> str | None:
        """Reconstruct exact live lineage or quarantine lineage-less paper state."""
        if context.mode == "paper" or context.exchange == ExchangeEnum.PAPER:
            logger.error(
                f"ZMQTrader: active order {db_order['client_order_id']} is "
                f"paper-mode but has NO resolved durable command lineage — "
                f"quarantining its canonical identity instead of installing "
                f"an untagged phantom pending route"
            )
            await self._record_recovery_shard_failure(
                compute_shard_key(
                    instrument=context.instrument,
                    exchange=cast(OrderExchange, context.exchange),
                    mode=ExecutionModeEnum.PAPER,
                    wallet_public_id=context.wallet_public_id,
                    strategy_tag=None,
                ),
                durable_wallet_public_id=context.wallet_public_id or None,
                anchor=db_order.get("created_at"),
            )
            return None
        return compute_shard_key(
            instrument=context.instrument,
            exchange=cast(OrderExchange, context.exchange),
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=context.wallet_public_id,
            strategy_tag=None,
        )

    async def _get_or_create_active_order_engine(
        self,
        *,
        engine_key: str,
        db_order: OrderRow,
        wallet_public_id: str,
        operator_public_id: str,
        strategy_tag: str | None = None,
    ) -> TradingEngineService | None:
        """Reuse or create the engine that owns an active order row.

        The strategy tag flows from the order's durable command lineage so
        a tagged paper order recreates (or reuses) its EXACT shard engine;
        the caller then verifies the engine's shard key against the durable
        lineage before installing the pending route.
        """
        engine = self.engines.get(engine_key)
        if engine is not None:
            incumbent_wallet = getattr(engine, "wallet_public_id", "") or ""
            if wallet_public_id and incumbent_wallet and incumbent_wallet != wallet_public_id:
                logger.error(
                    f"ZMQTrader: active-order engine {engine_key} serves wallet "
                    f"{incumbent_wallet} but the order belongs to {wallet_public_id} "
                    f"— refusing reuse; quarantining the projection"
                )
                self._recovery_certification_failed = True
                return None
            return engine
        engine = await self._create_engine_for_recovery(
            db_order["instrument"],
            db_order["exchange"],
            strategy_tag=strategy_tag,
            wallet_public_id=wallet_public_id,
            operator_public_id=operator_public_id,
        )
        if engine is None:
            return None
        self._register_recovered_engine(engine_key, engine)
        return engine

    def _sync_active_order_operator(
        self,
        engine_key: str,
        engine: TradingEngineService,
        db_order: OrderRow,
        operator_public_id: str,
    ) -> None:
        """Backfill or validate operator attribution for a recovered active order."""
        if not engine.operator_public_id and operator_public_id:
            engine.operator_public_id = operator_public_id
            return
        if (
            engine.operator_public_id
            and operator_public_id
            and engine.operator_public_id != operator_public_id
        ):
            logger.warning(
                f"ZMQTrader: operator conflict on {engine_key}: engine has "
                f"{engine.operator_public_id}, active order "
                f"{db_order['client_order_id']} has "
                f"{operator_public_id}; keeping existing engine "
                f"operator attribution. Investigate whether the two "
                f"orders belong to the same (wallet, instrument) but "
                f"different operators — this indicates a grant overlap "
                f"or a stale recovery row."
            )

    def _order_wallet_map(self) -> dict[str, str]:
        """Return the ``client_order_id -> dispatch wallet`` map, lazily built.

        Mirrors the lazy-init tolerance of the other routing indices so
        bare ``__new__`` coordinator instances in unit tests (which
        assign ``_order_shard_keys`` by hand) keep working.
        """
        wallets = getattr(self, "_order_shard_wallets", None)
        if wallets is None:
            wallets = {}
            self._order_shard_wallets = wallets
        return wallets

    def _poisoned_cids(self) -> set[str]:
        """Return the process-lifetime poisoned client-order-id tombstone set.

        A client order id enters this set when two owners (a different
        shard key or a different full wallet) both claim it — its owner
        can no longer be attributed truthfully. Once poisoned, a cid is
        refused at every re-registration and every fill for it is
        dropped, for the process lifetime: dropping the CID's own maps is
        not enough, because the first registrant's engine still holds it
        in the pending-coid index and would otherwise keep routing the
        cid's fills. Lazily built so bare ``__new__`` test coordinators
        keep working, mirroring :meth:`_order_wallet_map`.
        """
        poisoned = getattr(self, "_poisoned_client_order_ids", None)
        if poisoned is None:
            poisoned = set()
            self._poisoned_client_order_ids = poisoned
        return poisoned

    def _register_order_shard_key(
        self, client_order_id: str, shard_key: str, wallet_public_id: str = ""
    ) -> bool:
        """Register ``client_order_id -> full shard_key`` for the N>1 CID filter.

        Single registration point so the N>1 venue-event admission filter can
        route ACK/fills for an order to the owning coordinator. Only the FULL
        persisted shard key is ever stored — never a wallet-less or
        strategy-tag-less reconstruction, which would hash to a different owner.
        The dispatching owner's FULL wallet id rides along in
        ``_order_shard_wallets``: shard keys embed only a 48-bit wallet
        suffix, so the shard STRING alone cannot name which suffix twin owns
        the order — routing a wallet-less fill by process topology (whichever
        twin happens to be running) instead of this recorded owner would
        corrupt the other twin's position.

        Idempotent on an identical mapping; a known wallet backfills an
        earlier wallet-less registration. A CONFLICT (same client_order_id,
        different shard_key OR a different full wallet) is data corruption:
        since we cannot know which owner is correct, the mapping is DROPPED
        entirely, logged loudly, and the WHOLE projection certification fails
        — two owners claiming one order means fills can no longer be
        attributed truthfully, so the projection must not certify. The
        order's venue events then hard-drop as unknown rather than risk
        routing a fill to the wrong wallet/engine. A lost fill is recoverable
        by reconciliation; a mis-applied fill corrupts a position.

        Args:
            client_order_id: The venue client order id (unique per order).
            shard_key: The order's full persisted shard key.
            wallet_public_id: The dispatching owner's FULL wallet id
                (empty when the caller has no wallet attribution).

        Returns:
            True when the mapping is installed (or already identical);
            False on a conflict OR when the cid is already poisoned — the
            caller must not rely on the route.
        """
        if client_order_id in self._poisoned_cids():
            logger.error(
                f"ZMQTrader: refusing to (re-)register poisoned client_order_id "
                f"{client_order_id} — a prior owner conflict tombstoned it; a "
                f"corrupt cid must never resurrect a route"
            )
            self._recovery_certification_failed = True
            return False
        existing = self._order_shard_keys.get(client_order_id)
        existing_wallet = self._order_wallet_map().get(client_order_id, "")
        shard_conflict = existing is not None and existing != shard_key
        wallet_conflict = bool(
            wallet_public_id and existing_wallet and existing_wallet != wallet_public_id
        )
        if shard_conflict or wallet_conflict:
            logger.error(
                "ZMQTrader: conflicting owner for client_order_id {}: "
                "existing={}/{} incoming={}/{}; POISONING the cid, dropping the "
                "mapping and releasing any pending route so its venue events "
                "hard-drop as unknown rather than risk a mis-routed fill, and "
                "failing the whole projection certification "
                "(investigate shard-key corruption)",
                client_order_id,
                existing,
                existing_wallet or "?",
                shard_key,
                wallet_public_id or "?",
            )
            self._order_shard_keys.pop(client_order_id, None)
            self._order_wallet_map().pop(client_order_id, None)
            self._poisoned_cids().add(client_order_id)
            pending_engine = self._engines_by_pending_coid.get(client_order_id)
            if pending_engine is not None:
                pending_engine.clear_pending_intent(client_order_id)
            self._recovery_certification_failed = True
            return False
        self._order_shard_keys[client_order_id] = shard_key
        if wallet_public_id:
            self._order_wallet_map()[client_order_id] = wallet_public_id
        return True

    def _mark_order_in_flight(
        self,
        engine: TradingEngineService,
        client_order_id: str,
    ) -> bool:
        """Hydrate in-flight order state on a recovered engine.

        The CID route is registered BEFORE any engine state mutates: a
        registration conflict must not leave a half-installed pending
        engine behind (the phantom would win exact pending-CID routing
        over the order's true shard).

        Returns:
            True when the pending state was installed; False when the
            CID registration conflicted and the engine was left
            untouched.
        """
        if not self._register_order_shard_key(
            client_order_id,
            engine._shard_key,
            getattr(engine, "wallet_public_id", "") or "",
        ):
            return False
        engine.track_pending_intent(client_order_id)
        return True

    def _build_position_cycle_insert_row(
        self,
        *,
        engine: TradingEngineService,
        instrument_public_id: str,
        direction: str,
        max_qty: float,
        opened_at: datetime,
        timestamp: datetime,
        session_id: str,
        sequence_id: int,
    ) -> PositionCycleInsertRow:
        """Build a position-cycle insert payload from engine identity and fill state."""
        return {
            "instrument_public_id": instrument_public_id,
            "exchange": str(engine.exchange),
            "mode": str(engine.mode),
            "shard_key": engine._shard_key,
            "wallet_public_id": engine.wallet_public_id,
            "operator_public_id": engine.operator_public_id or None,
            "direction": direction,
            "max_qty": max_qty,
            "status": "open",
            "opened_at": opened_at,
            "opening_command_public_id": None,
            "session_id": session_id,
            "sequence_id": sequence_id,
            "timestamp": timestamp,
        }

    @staticmethod
    def _describe_position_cycle(position_qty: float) -> tuple[str, float]:
        """Return the current direction label and absolute size."""
        return ("long" if position_qty > 0 else "short", abs(position_qty))

    async def _reconcile_position_cycles(self) -> None:
        """Reconcile position_cycles rows against recovered engine state.

        Iterates ``self.engines`` (engines are the recovery source of
        truth — full replay rebuilds ``engine.position_qty`` but not
        ``TradeService``, so keying this off TradeService would miss
        exactly the shards it is meant to repair). For each engine
        with a valid wallet identity, four cases are handled:

        1. **Recovered flat + stale open row**: a cycle was open when
           the coordinator went down and the position returned to flat
           during the downtime. Close the stale row so the next live
           fill does not reuse it. Cache stays empty.
        2. **Recovered non-flat + matching open row**: the common warm
           restart case. Hydrate ``ShardState.active_cycle_public_id``
           / ``active_cycle_max_qty`` from the DB row. Additionally,
           if the recovered ``abs(position_qty)`` exceeds the stored
           ``max_qty`` (position scaled up during downtime beyond the
           last checkpointed peak), bump the peak so the next
           :meth:`_sync_position_cycle_on_fill` scale_up guard is
           monotonic.
        3. **Recovered non-flat + opposite-direction open row**: the
           position flipped during downtime. Use
           :meth:`Repository.flip_position_cycle` to atomically close
           the stale cycle and open a new one matching the recovered
           direction, then hydrate the cache to the new row. If the
           instrument cannot be resolved, degrade to close-only:
           shut the stale cycle, leave the new leg uncovered, and
           clear the cache — the same trade-off applied by the live
           fill path.
        4. **Recovered non-flat + no open row**: bootstrap a synthetic
           cycle so the live fill path has a target on the next
           scale_up / close / flip.

        Engines with degraded wallet attribution (``wallet_public_id``
        falsy, e.g. a checkpoint whose ``wallet_short`` no longer
        resolves on this node) are skipped fail-closed; any orphan
        cycles left behind are closed by an operator via the
        position-cycle orphan admin endpoints. Engines whose
        ``native_symbol`` cannot be resolved to an
        ``instrument_public_id`` at bootstrap time are logged and
        skipped; a later live fill via
        :meth:`_sync_position_cycle_on_fill` will retry the resolution.
        """
        if not self.engines:
            return
        now = datetime.now(UTC)
        eligible_shards = [
            engine._shard_key for engine in self.engines.values() if engine.wallet_public_id
        ]
        open_cycles: dict[str, PositionCycleRow] = (
            await self.repository.get_open_position_cycles_for_shards(eligible_shards, as_of=now)
            if eligible_shards
            else {}
        )
        trusted = getattr(self, "_trusted_recovery_shards", None)
        for engine_key, engine in self.engines.items():
            shard_key = engine._shard_key
            if trusted is not None and shard_key not in trusted:
                logger.warning(
                    "ZMQTrader: position_cycle reconcile skipped for {} — recovered "
                    "state is not positively certified (active-order-only or failed "
                    "recovery); flatness must not be inferred",
                    shard_key,
                )
                continue
            existing = open_cycles.get(shard_key)
            await self._reconcile_position_cycle_for_engine(engine_key, engine, existing, now)

    async def _reconcile_position_cycle_for_engine(
        self,
        engine_key: str,
        engine: TradingEngineService,
        existing: PositionCycleRow | None,
        now: datetime,
    ) -> None:
        """Reconcile the persisted cycle row for one recovered engine.

        ``existing`` and ``now`` are supplied by the parent
        :meth:`_reconcile_position_cycles` so the entire engine-set
        shares one batched ``get_open_position_cycles_for_shards``
        result and one bus timestamp.
        """
        if not engine.wallet_public_id:
            logger.warning(
                "ZMQTrader: position_cycle reconcile skipped "
                "(degraded identity) engine={} shard={}",
                engine_key,
                engine._shard_key,
            )
            return
        shard_key = engine._shard_key
        position_qty = engine.position_qty
        shard = self.trade_service._get_or_create_shard(shard_key)
        if abs(position_qty) < 1e-12:
            await self._reconcile_flat_position_cycle(
                engine_key=engine_key,
                shard_key=shard_key,
                existing=existing,
                shard=shard,
                now=now,
            )
            return
        current_direction, current_abs = self._describe_position_cycle(position_qty)
        if existing is not None:
            await self._reconcile_existing_position_cycle(
                engine_key=engine_key,
                engine=engine,
                shard_key=shard_key,
                existing=existing,
                shard=shard,
                current_direction=current_direction,
                current_abs=current_abs,
                now=now,
            )
            return
        await self._bootstrap_reconciled_position_cycle(
            engine_key=engine_key,
            engine=engine,
            shard_key=shard_key,
            shard=shard,
            current_direction=current_direction,
            current_abs=current_abs,
            now=now,
        )

    async def _reconcile_flat_position_cycle(
        self,
        *,
        engine_key: str,
        shard_key: str,
        existing: PositionCycleRow | None,
        shard: ShardState,
        now: datetime,
    ) -> None:
        """Close any stale open cycle when recovery finds the shard flat."""
        if existing is None:
            return
        await self.repository.close_position_cycle(
            cycle_public_id=existing["public_id"],
            closed_at=now,
            closing_command_public_id=None,
            bus_time=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(f"reconcile.{shard_key}"),
        )
        logger.info(
            "ZMQTrader: position_cycle reconcile closed stale cycle "
            "(recovered flat) engine={} shard={} cycle={}",
            engine_key,
            shard_key,
            existing["public_id"],
        )
        shard.active_cycle_public_id = None
        shard.active_cycle_max_qty = 0.0

    async def _reconcile_existing_position_cycle(
        self,
        *,
        engine_key: str,
        engine: TradingEngineService,
        shard_key: str,
        existing: PositionCycleRow,
        shard: ShardState,
        current_direction: str,
        current_abs: float,
        now: datetime,
    ) -> None:
        """Handle warm-restart hydration or direction-mismatch recovery."""
        if existing["direction"] == current_direction:
            await self._hydrate_reconciled_position_cycle(
                engine_key=engine_key,
                shard_key=shard_key,
                existing=existing,
                shard=shard,
                current_abs=current_abs,
                now=now,
            )
            return
        await self._reconcile_direction_mismatch_cycle(
            engine_key=engine_key,
            engine=engine,
            shard_key=shard_key,
            existing=existing,
            shard=shard,
            current_direction=current_direction,
            current_abs=current_abs,
            now=now,
        )

    async def _hydrate_reconciled_position_cycle(
        self,
        *,
        engine_key: str,
        shard_key: str,
        existing: PositionCycleRow,
        shard: ShardState,
        current_abs: float,
        now: datetime,
    ) -> None:
        """Hydrate the shard cache from the existing open cycle row."""
        shard.active_cycle_public_id = existing["public_id"]
        shard.active_cycle_max_qty = existing["max_qty"]
        if current_abs <= existing["max_qty"]:
            logger.info(
                "ZMQTrader: position_cycle reconcile hydrated cache engine={} shard={} cycle={}",
                engine_key,
                shard_key,
                existing["public_id"],
            )
            return
        await self.repository.update_position_cycle_max_qty(
            cycle_public_id=existing["public_id"],
            new_max_qty=current_abs,
            bus_time=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(f"reconcile.{shard_key}"),
        )
        shard.active_cycle_max_qty = current_abs
        logger.info(
            "ZMQTrader: position_cycle reconcile bumped max_qty "
            "engine={} shard={} cycle={} old_max={} new_max={}",
            engine_key,
            shard_key,
            existing["public_id"],
            existing["max_qty"],
            current_abs,
        )

    async def _reconcile_direction_mismatch_cycle(
        self,
        *,
        engine_key: str,
        engine: TradingEngineService,
        shard_key: str,
        existing: PositionCycleRow,
        shard: ShardState,
        current_direction: str,
        current_abs: float,
        now: datetime,
    ) -> None:
        """Flip the stale cycle, or degrade to close-only if identity cannot be resolved."""
        instrument_public_id = await self.repository.get_instrument_public_id_by_symbol(
            native_symbol=engine.instrument,
            exchange=str(engine.exchange),
            as_of=now,
        )
        if instrument_public_id is None:
            await self.repository.close_position_cycle(
                cycle_public_id=existing["public_id"],
                closed_at=now,
                closing_command_public_id=None,
                bus_time=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(f"reconcile.{shard_key}"),
            )
            shard.active_cycle_public_id = None
            shard.active_cycle_max_qty = 0.0
            logger.warning(
                "ZMQTrader: position_cycle reconcile degraded flip to close-only "
                "(direction mismatch + unresolved instrument) "
                "engine={} shard={} db_direction={} current_direction={}",
                engine_key,
                shard_key,
                existing["direction"],
                current_direction,
            )
            return
        flip_row = self._build_position_cycle_insert_row(
            engine=engine,
            instrument_public_id=instrument_public_id,
            direction=current_direction,
            max_qty=current_abs,
            opened_at=shard.position.position_opened_at or now,
            timestamp=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(f"reconcile.{shard_key}"),
        )
        _id, new_pid = await self.repository.flip_position_cycle(
            close_cycle_public_id=existing["public_id"],
            new_open_row=flip_row,
            bus_time=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(f"reconcile.{shard_key}"),
        )
        shard.active_cycle_public_id = new_pid
        shard.active_cycle_max_qty = current_abs
        logger.info(
            "ZMQTrader: position_cycle reconcile flipped stale cycle "
            "engine={} shard={} old={} new={} db_direction={} current_direction={}",
            engine_key,
            shard_key,
            existing["public_id"],
            new_pid,
            existing["direction"],
            current_direction,
        )

    async def _bootstrap_reconciled_position_cycle(
        self,
        *,
        engine_key: str,
        engine: TradingEngineService,
        shard_key: str,
        shard: ShardState,
        current_direction: str,
        current_abs: float,
        now: datetime,
    ) -> None:
        """Insert a synthetic open cycle for a recovered non-flat shard."""
        instrument_public_id = await self.repository.get_instrument_public_id_by_symbol(
            native_symbol=engine.instrument,
            exchange=str(engine.exchange),
            as_of=now,
        )
        if instrument_public_id is None:
            logger.warning(
                "ZMQTrader: position_cycle reconcile skipped "
                "(unresolved instrument) engine={} shard={} symbol={}",
                engine_key,
                shard_key,
                engine.instrument,
            )
            return
        bootstrap_row = self._build_position_cycle_insert_row(
            engine=engine,
            instrument_public_id=instrument_public_id,
            direction=current_direction,
            max_qty=current_abs,
            opened_at=shard.position.position_opened_at or now,
            timestamp=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(f"reconcile.{shard_key}"),
        )
        _id, new_pid = await self.repository.insert_position_cycle(bootstrap_row)
        shard.active_cycle_public_id = new_pid
        shard.active_cycle_max_qty = current_abs
        logger.info(
            "ZMQTrader: position_cycle reconcile bootstrapped "
            "engine={} shard={} cycle={} direction={} qty={}",
            engine_key,
            shard_key,
            new_pid,
            current_direction,
            current_abs,
        )

    async def _resolve_instrument_specs(
        self, instrument: str, exchange: str
    ) -> dict[str, InstrumentSpec]:
        """Load execution sizing evidence, with simulation defaults only for paper."""
        paper = exchange == ExchangeEnum.PAPER
        sizing = InstrumentSpec(tick_size=0.01, lot_size=0.0001) if paper else InstrumentSpec()
        try:
            now = datetime.now(UTC)
            inst_pid = await self.repository.get_instrument_public_id_by_symbol(
                native_symbol=instrument, exchange=exchange, as_of=now
            )
            if not isinstance(inst_pid, str) or not inst_pid:
                return {instrument: sizing} if paper else {}
            spec = await self.repository.get_instrument_spec(inst_pid, as_of=now)
            route = (
                await self.repository.get_instrument_tick_route(inst_pid, as_of=now)
                if paper
                else None
            )
        except Exception:
            logger.opt(exception=True).debug(
                "InstrumentSpec lookup failed for {}/{}", instrument, exchange
            )
            return {instrument: sizing} if paper else {}
        sizing["public_id"] = inst_pid
        if route is not None:
            sizing["source_exchange"] = route["source_exchange"]
        if isinstance(spec, dict):
            self._populate_instrument_sizing(sizing, spec, paper=paper)
        return {instrument: sizing}

    @staticmethod
    def _populate_instrument_sizing(
        sizing: InstrumentSpec, spec: InstrumentSpecRow, *, paper: bool
    ) -> None:
        """Copy observed precision and quantity units into the engine spec."""
        tick = spec.get("tick_size")
        lot = spec.get("lot_size")
        if tick is not None:
            sizing["tick_size"] = tick
        if lot is not None:
            sizing["lot_size"] = lot
        if not paper:
            sizing["quantity_unit"] = spec.get("quantity_unit")
            sizing["native_order_quantity_unit"] = spec.get("native_order_quantity_unit")
            sizing["contract_size"] = spec.get("contract_size")
            sizing["contract_payoff_model"] = spec.get("contract_payoff_model")

    async def _create_engine_for_recovery(
        self,
        instrument: str,
        exchange_str: str,
        strategy_tag: str | None = None,
        wallet_public_id: str = "",
        operator_public_id: str = "",
    ) -> TradingEngineService | None:
        """Create a TradingEngineService for recovery if exchange is valid."""
        valid_exchanges = get_args(OrderExchange)
        if exchange_str not in valid_exchanges:
            return None
        exchange = cast(OrderExchange, exchange_str)
        assert self.msg_publisher is not None
        await self._ensure_instrument(instrument, exchange=exchange)
        risk = RiskEvaluator(
            RiskConfigModel(
                r_per_trade=self.settings.risk_r_per_trade,
                max_leverage=self.settings.risk_max_leverage,
                max_drawdown=self.settings.risk_max_drawdown,
            )
        )
        specs_map = await self._resolve_instrument_specs(instrument, exchange)
        repo_for_engine = (
            self.repository if isinstance(self.repository, SQLAlchemyRepository) else None
        )
        return TradingEngineService(
            instrument,
            execution_socket=self.msg_publisher,
            risk=risk,
            cfg=EngineConfigModel(),
            instrument_specs=specs_map,
            exchange=exchange,
            repository=repo_for_engine,
            outbox=self.outbox,
            strategy_tag=strategy_tag,
            wallet_public_id=wallet_public_id,
            operator_public_id=operator_public_id,
            ownership=self._ownership,
            caps_enforcer=self._caps_enforcer,
        )

    async def _handle_settings_update(self, payload: bytes) -> None:
        """Re-read a setting that was changed or deleted elsewhere in the system.

        Args:
            payload: JSON-encoded settings change data.
        """
        try:
            message = SettingChangedData.from_json(payload.decode("utf-8"))
            settings_service = SettingsService.get_instance()
            if settings_service:
                await settings_service.refresh_key(message.key)
                logger.info(f"ZMQTrader: Setting {message.key} refreshed via ZMQ event")
        except Exception as e:
            logger.error(f"ZMQTrader: Error handling settings update: {e}")

    async def _dispatch_order_event(self, topic: str, payload: bytes) -> None:
        """Dispatch order event to appropriate handler based on message type.

        Uses parse_message() to determine message type and routes accordingly
        ExecutionData -> _handle_execution_fill
        OrderData -> _handle_order_status
        OrderEventData -> _handle_order_event

        Under multi-instance partitioning
        (``instance_count > 1``) the shared ZMQ broker delivers every
        venue event to every coordinator. This method drops events that
        don't belong to this coordinator BEFORE the handlers would
        otherwise fall back to the flat ``{exchange}.{instrument}``
        shard key and mutate local :class:`TradeService` state for
        foreign-instance orders. Three gate states
        1. Empty ``client_order_id`` under N>1 — impossible to route
           deterministically; drop. (N=1 preserves existing
           fallthrough for legacy payload shapes.)
        2. Unknown ``client_order_id`` under N>1 — belongs to another
           coordinator (or is a late-arrival after this instance's
           state was rebuilt without it); drop.
        3. Known ``client_order_id`` with a shard NOT owned by this
           instance — defensive check against inconsistency between
           ``_order_shard_keys`` population and ownership; drop.

        Args:
            topic: ZMQ topic (e.g., "orders.events.kraken.BTC-USD.executed").
            payload: JSON-encoded message data.
        """
        try:
            msg = parse_message(payload.decode("utf-8"))
        except MessageParseError as e:
            logger.error(f"ZMQTrader: Invalid orders.events payload on {topic}: {e}")
            return
        if not isinstance(msg, ExecutionData | OrderData | OrderEventData):
            logger.debug(f"ZMQTrader: Ignoring orders.events message type={msg.type} on {topic}")
            return
        client_order_id = msg.client_order_id
        retired = None if isinstance(msg, OrderData) else self._retired_route(msg)
        owned_shard_key = self._order_shard_keys.get(client_order_id) or (
            retired.shard if retired else None
        )
        if self._ownership is not None and self._ownership.instance_count > 1:
            if not client_order_id:
                logger.debug(
                    "ZMQTrader: dropping venue event with empty client_order_id "
                    "under N>1 partitioning: topic={}",
                    topic,
                )
                return
            if not owned_shard_key:
                logger.debug(
                    "ZMQTrader: dropping venue event with unknown client_order_id "
                    "under N>1 partitioning: cid={}, topic={}",
                    client_order_id,
                    topic,
                )
                return
        if self._ownership is not None and client_order_id and owned_shard_key:
            if not self._ownership.owns(owned_shard_key):
                logger.debug(
                    "ZMQTrader: dropping venue event for foreign shard: cid={}, shard={}",
                    client_order_id,
                    owned_shard_key,
                )
                return
        if isinstance(msg, ExecutionData):
            await self._handle_execution_fill(topic, msg)
        elif isinstance(msg, OrderData):
            await self._handle_order_status(topic, msg)
        else:
            await self._handle_order_event(topic, msg)

    def _recent_terminal_route(self, client_id: str) -> _RetiredOrderRoute | None:
        """Look up a recently released terminal in the bounded retired-order index."""
        route = self._rearm_retired_cids.get(client_id)
        if route is None or time.monotonic() >= route.expires_at:
            return None
        return route

    def _retired_route(self, msg: ExecutionData | OrderEventData) -> _RetiredOrderRoute | None:
        """Find who owned a retired order, for a fill also after the route expired.

        The expiry keeps a repeated terminal from holding the engine again. A
        fill is money that the executor has booked, so it reaches its owner as
        long as the bounded index still knows the order.

        Args:
            msg: Fill or terminal of the order.

        Returns:
            The recorded route, or ``None`` when it is unknown or has expired.
        """
        if isinstance(msg, ExecutionData):
            return self._rearm_retired_cids.get(msg.client_order_id)
        return self._recent_terminal_route(msg.client_order_id)

    def _find_engine_for_fill(
        self, fill: ExecutionData | OrderEventData
    ) -> TradingEngineService | None:
        """Find the engine that owns a fill or a terminal reporting fills.

        Searches engines in three passes:
        1. Exact match on pending_client_order_id (current in-flight order),
           verified against the fill's full wallet AND the order's dispatched
           shard mapping — a disagreement on either quarantines and drops.
        2. Dispatched-shard mapping, selected by (exact shard, full wallet):
           suffix-twin wallets legally share a shard STRING, so the shard
           text alone must never pick an engine when the fill carries a
           wallet. A wallet-less fill resolves only when exactly one engine
           serves the shard; twins are indistinguishable and drop.
        3. Only executions may use the wallet or instrument fallback. A
           terminal requires evidence of ownership of this exact order.

        Args:
            fill: Execution or terminal to match.

        Returns:
            Matching engine or None if no engine found.
        """
        if fill.client_order_id in self._poisoned_cids():
            logger.error(
                f"ZMQTrader: dropping fill for poisoned/conflicting client_order_id "
                f"{fill.client_order_id} — a prior owner conflict tombstoned it; its "
                f"fills can no longer be attributed truthfully"
            )
            self._recovery_certification_failed = True
            return None
        mapped_shard = self._order_shard_keys.get(fill.client_order_id)
        exact_match = self._find_engine_by_pending_client_order_id(fill.client_order_id)
        if exact_match is not None:
            engine_wallet = getattr(exact_match, "wallet_public_id", "") or ""
            if fill.wallet_public_id and engine_wallet and fill.wallet_public_id != engine_wallet:
                logger.error(
                    f"ZMQTrader: fill {fill.client_order_id} wallet "
                    f"{fill.wallet_public_id} disagrees with its pending engine's "
                    f"wallet {engine_wallet} — quarantining the projection and "
                    f"dropping the fill from shard routing"
                )
                self._recovery_certification_failed = True
                return None
            engine_shard = getattr(exact_match, "_shard_key", None)
            if (
                mapped_shard is not None
                and engine_shard is not None
                and (mapped_shard != engine_shard)
            ):
                logger.error(
                    f"ZMQTrader: fill {fill.client_order_id} pending engine serves "
                    f"shard {engine_shard} but the order was dispatched for "
                    f"{mapped_shard} — quarantining the projection and dropping "
                    f"the fill from shard routing"
                )
                self._recovery_certification_failed = True
                return None
            dispatch_wallet = self._order_wallet_map().get(fill.client_order_id, "")
            if dispatch_wallet and engine_wallet and dispatch_wallet != engine_wallet:
                logger.error(
                    f"ZMQTrader: fill {fill.client_order_id} pending engine serves "
                    f"wallet {engine_wallet} but the order was dispatched for "
                    f"wallet {dispatch_wallet} — quarantining the projection and "
                    f"dropping the fill from shard routing"
                )
                self._recovery_certification_failed = True
                return None
            return exact_match
        if mapped_shard is not None:
            return self._find_engine_by_mapped_shard(fill, mapped_shard)
        if retired := self._retired_route(fill):
            return self._find_engine_by_mapped_shard(fill, retired.shard, retired.wallet)
        if isinstance(fill, OrderEventData):
            return None
        return self._find_engine_by_fill_scope(fill)

    def _find_engine_by_mapped_shard(
        self, fill: ExecutionData | OrderEventData, mapped_shard: str, retired_wallet: str = ""
    ) -> TradingEngineService | None:
        """Resolve a dispatched-shard mapping to exactly one wallet-verified engine.

        Shard keys embed only a 48-bit wallet suffix, so two engines
        (suffix twins) can legally serve one shard STRING — and the set
        of RUNNING engines is process topology, not truth (the owning
        twin may simply have failed to recover). The owner is therefore
        resolved by FULL wallet: the fill's own wallet when present,
        cross-checked against the wallet recorded at dispatch; else the
        recorded dispatch wallet; only a fully legacy mapping (no wallet
        anywhere) falls back to a sole-candidate match. Anything else —
        no candidate, a wallet disagreement, or indistinguishable twins
        — quarantines the projection and drops the fill. A missing engine
        quarantines only this instrument until restart recovery; contradictory
        ownership still fails global certification. A lost fill is recoverable
        by reconciliation, a mis-applied fill corrupts a position.
        """
        mapping_wallet = retired_wallet or self._order_wallet_map().get(fill.client_order_id, "")
        fill_wallet = fill.wallet_public_id or ""
        if fill_wallet and mapping_wallet and fill_wallet != mapping_wallet:
            logger.error(
                f"ZMQTrader: fill {fill.client_order_id} wallet {fill_wallet} "
                f"disagrees with the wallet recorded at dispatch "
                f"({mapping_wallet}) — quarantining the projection and dropping "
                f"the fill"
            )
            self._recovery_certification_failed = True
            return None
        mapped_scope = parse_shard_key(mapped_shard)
        if mapped_scope is None or mapped_scope[:2] != (fill.exchange, fill.instrument):
            logger.error(
                "TraderCoordinator: fill {} scope {}/{} contradicts dispatched shard {}; "
                "failing global certification",
                fill.client_order_id,
                fill.exchange,
                fill.instrument,
                mapped_shard,
            )
            self._recovery_certification_failed = True
            return None
        candidates = [
            engine
            for engine in self.engines.values()
            if getattr(engine, "_shard_key", None) == mapped_shard
        ]
        if not candidates:
            self._quarantine_unowned_fill(fill)
            return None
        owner_wallet = fill_wallet or mapping_wallet
        if owner_wallet:
            walleted = [
                engine
                for engine in candidates
                if (getattr(engine, "wallet_public_id", "") or "") == owner_wallet
            ]
            if len(walleted) == 1:
                return walleted[0]
            logger.error(
                f"ZMQTrader: fill {fill.client_order_id} (owner wallet "
                f"{owner_wallet}) maps to dispatched shard {mapped_shard} but "
                f"{len(walleted)} of {len(candidates)} engines on that shard agree "
                f"on the FULL wallet — refusing wallet guesswork; quarantining the "
                f"projection and dropping the fill"
            )
            self._recovery_certification_failed = True
            return None
        if len(candidates) == 1:
            return candidates[0]
        logger.error(
            f"ZMQTrader: wallet-less fill {fill.client_order_id} maps to dispatched "
            f"shard {mapped_shard} served by {len(candidates)} engines — an exact "
            f"single owner is required; quarantining the projection and dropping "
            f"the fill"
        )
        self._recovery_certification_failed = True
        return None

    def _quarantine_unowned_fill(self, fill: ExecutionData | OrderEventData) -> None:
        """Refuse new exposure and projections for an unconsumed instrument fill.

        Missing process topology is not contradictory ownership evidence. Keep
        the affected instrument closed until restart recovery can replay durable
        fills, without invalidating unrelated instruments' certification.
        """
        self._unowned_fill_scopes = getattr(self, "_unowned_fill_scopes", set())
        if (fill.exchange, fill.instrument) in self._unowned_fill_scopes:
            return
        self._unowned_fill_scopes.add((fill.exchange, fill.instrument))
        logger.error(
            "TraderCoordinator: fill {} has no owning engine for {}/{}; "
            "instrument execution and projections quarantined until restart recovery",
            fill.client_order_id,
            fill.exchange,
            fill.instrument,
        )

    def _find_engine_by_pending_client_order_id(
        self,
        client_order_id: str,
    ) -> TradingEngineService | None:
        """Find the engine owning the in-flight client_order_id.

        O(1) lookup against an index maintained by
        :py:meth:`_on_engine_pending_coid_change` (registered as the
        engine's ``pending_coid_listener`` at creation/recovery time).
        Falls back to a linear scan only when ``self.engines`` is no
        longer the auto-indexing :py:class:`_EngineRegistry` instance
        (test fixtures that replace the dict wholesale).
        """
        if isinstance(self.engines, _EngineRegistry):
            return self._engines_by_pending_coid.get(client_order_id)
        for engine in self.engines.values():
            current = getattr(engine, "pending_client_order_id", None)
            intents = getattr(engine, "pending_intents", ())
            if client_order_id == current or client_order_id in intents:
                return engine
        return None

    def _find_engine_by_fill_scope(self, fill: ExecutionData) -> TradingEngineService | None:
        """Match a fill by wallet-aware or legacy instrument scope.

        Delegates to :py:meth:`_find_engine_by_scope_values` — one source
        of truth for the walleted-frames-never-fall-back-to-legacy rule.
        """
        return self._find_engine_by_scope_values(
            fill.exchange, fill.instrument, fill.wallet_public_id
        )

    def _find_engine_by_scope_values(
        self,
        exchange: str,
        instrument: str,
        wallet_public_id: str | None,
    ) -> TradingEngineService | None:
        """Match an engine by wallet-aware or legacy instrument scope.

        O(1) lookup against scope indices populated when an engine is
        registered via :py:meth:`_register_engine_for_lookup`. The
        wallet-aware path requires a non-empty ``wallet_public_id`` on
        both the frame and the engine — a WALLET-SCOPED frame never
        falls back to the legacy (exchange, instrument) lookup (the
        legacy index is populated unconditionally, so a fallback could
        match wallet A's engine for wallet B's order), matching the
        prior linear-scan semantics. BOTH scope levels refuse an
        ambiguous match: a scope whose registered engines span more
        than one exact shard (tag siblings, suffix twins, or multiple
        wallets on the legacy scope) cannot name a single truthful
        owner, so first-wins routing would silently feed the wrong
        shard — the projection quarantines instead. Falls back to a
        linear scan only when ``self.engines`` is no longer the
        auto-indexing :py:class:`_EngineRegistry` instance.
        """
        if isinstance(self.engines, _EngineRegistry):
            if wallet_public_id:
                scope = (exchange, instrument, wallet_public_id)
                if len(getattr(self, "_scope_shard_keys", {}).get(scope, set())) > 1:
                    logger.error(
                        f"ZMQTrader: scope {scope} serves MULTIPLE exact shards — "
                        f"refusing ambiguous fallback routing; quarantining the "
                        f"projection"
                    )
                    self._recovery_certification_failed = True
                    return None
                return self._engines_by_scope.get(scope)
            legacy_scope = (exchange, instrument)
            if len(getattr(self, "_legacy_scope_shard_keys", {}).get(legacy_scope, set())) > 1:
                logger.error(
                    f"ZMQTrader: legacy scope {legacy_scope} serves MULTIPLE exact "
                    f"shards — refusing ambiguous wallet-less fallback routing; "
                    f"quarantining the projection"
                )
                self._recovery_certification_failed = True
                return None
            return self._engines_by_scope_legacy.get(legacy_scope)
        if wallet_public_id:
            matches = [
                engine
                for engine in self.engines.values()
                if getattr(engine, "instrument", None) == instrument
                and getattr(engine, "exchange", None) == exchange
                and getattr(engine, "wallet_public_id", None) == wallet_public_id
            ]
            return self._sole_scope_match(matches, (exchange, instrument, wallet_public_id))
        matches = [
            engine
            for engine in self.engines.values()
            if getattr(engine, "instrument", None) == instrument
            and getattr(engine, "exchange", None) == exchange
        ]
        return self._sole_scope_match(matches, (exchange, instrument))

    def _sole_scope_match(
        self,
        matches: list[TradingEngineService],
        scope: tuple[str, ...],
    ) -> TradingEngineService | None:
        """Return the scope's single engine, refusing multi-owner ambiguity.

        Linear-scan twin of the registry-index ambiguity refusal: when
        the matched engines span more than one (exact shard key, FULL
        wallet) owner the scope cannot name a single truthful target —
        suffix twins legally share the shard STRING, so the string alone
        under-counts owners — and the projection quarantines instead of
        first-wins routing.
        """
        if not matches:
            return None
        owners = {
            (
                getattr(engine, "_shard_key", None),
                getattr(engine, "wallet_public_id", "") or "",
            )
            for engine in matches
        }
        if len(owners) > 1:
            logger.error(
                f"ZMQTrader: scope {scope} serves MULTIPLE exact owners — "
                f"refusing ambiguous fallback routing; quarantining the projection"
            )
            self._recovery_certification_failed = True
            return None
        return matches[0]

    def _build_order_resolution(self) -> OrderResolutionGuard | None:
        """Build the durable order-resolution guard when a SQL repository is wired.

        Returns:
            The guard, or None for repositories without the guard tables.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        return OrderResolutionGuard(OrderResolutionStore(self.repository))

    def _unreviewed_fill_events(self, events: list[VenueEventRow]) -> list[VenueEventRow]:
        """Omit live fill observations explicitly covered by an audited owner reset."""
        guard = getattr(self, "order_resolution", None)
        if guard is None:
            return events
        return [event for event in events if not guard.is_owner_reviewed(event)]

    def _bookable_recovery_events(self, events: list[VenueEventRow]) -> list[VenueEventRow]:
        """Validate full evidence first, then omit held fills from the position fold."""
        guard = getattr(self, "order_resolution", None)
        if guard is None:
            return events
        return [
            event
            for event in events
            if not guard.blocks_replay(event) and not guard.is_owner_reviewed(event)
        ]

    async def _rebuild_order_resolution(self) -> None:
        """Rebuild the guards from durable state after recovery; a restart clears none.

        Every recovered live order gets a guard unless it has one. Fills the
        recovered projection already booked for a guarded order are recorded
        with a fresh checkpoint, so proof compares them with the venue.
        """
        guard = self.order_resolution
        if guard is None:
            return
        rows = [row for row in map(guard_row_for_order, self._active_live_orders) if row]
        await guard.rebuild(rows)
        for key in guard.unresolved_keys():
            await self._adopt_recovered_bookings(guard, key)
        logger.info(
            "ZMQTrader: order resolution rebuilt with {} unresolved order(s)",
            len(guard.unresolved_keys()),
        )

    async def _adopt_recovered_bookings(self, guard: OrderResolutionGuard, key: GuardKey) -> None:
        """Record the recovered projection's fills of one guarded order as booked."""
        scope = guard.scope_of(key)
        if scope is None:
            return
        client_order_id = key.client_order_id
        events = await self.repository.get_fill_venue_events_for_order_identity(
            client_order_id=client_order_id,
            wallet_public_id=key.wallet_public_id,
            mode=ExecutionModeEnum.LIVE,
            exchange=key.exchange,
            exchange_order_id=None,
        )
        shard_key = await self._recovered_booking_shard(key, scope, events)
        if shard_key is None:
            return
        await self._enrich_futures_multipliers(self._unreviewed_fill_events(events))
        confirmed = self._confirmed_booking_fills(events)
        if confirmed is None:
            logger.error("Refusing conflicting recovered fill evidence for {}", client_order_id)
            return
        snapshot = self.trade_service.snapshot_for_checkpoint(shard_key)
        seen = set(json.loads(str(snapshot["seen_exec_ids"])))
        booked = await guard.booked_exec_keys(key)
        if guard.key_of(key) is None:
            return
        booked.update(
            row["exec_key"]
            for row in self._unbooked_fills.get(shard_key, [])
            if row["wallet_public_id"] == key.wallet_public_id
            and row["exchange"] == key.exchange
            and row["client_order_id"] == client_order_id
        )
        rows: list[BookedFillInsertRow] = []
        for event in confirmed:
            if not booked.isdisjoint(fill_aliases(event)):
                continue
            row = _booked_fill_from_event(event, shard_key)
            if row is not None and row["exec_key"] in seen:
                rows.append(row)
        if rows:
            self._unbooked_fills.setdefault(shard_key, []).extend(rows)
            await self._commit_checkpoint(shard_key)
        await guard.resolve(key)

    def _confirmed_booking_fills(self, events: list[VenueEventRow]) -> list[VenueEventRow] | None:
        """Only collapse redeliveries that agree on their complete durable fill witness."""
        if not self._fill_events_sound(self._unreviewed_fill_events(events)):
            return None
        fills = self._bookable_recovery_events(events)
        unique = self.trade_service.dedup_fill_events(fills)
        if len(unique) != len(fills):
            observed = {alias for event in fills for alias in fill_aliases(event)}
            replayed = {alias for event in unique for alias in fill_aliases(event)}
            if not aliases_cover_same_fills(observed, replayed, fills):
                return None
        return unique

    async def _recovered_booking_shard(
        self, key: GuardKey, scope: GuardScope, events: list[VenueEventRow]
    ) -> str | None:
        """Require one recovered owner for every durable fill of a guarded live order.

        A wallet and instrument can have several shards. An execution id seen
        on a sibling proves nothing about the order. The scoped observations
        must agree with each other and with any durable command lineage.
        """
        shards = {event["shard_key"] for event in events}
        if len(shards) != 1 or any(event["instrument"] != scope[2] for event in events):
            return None
        shard_key = shards.pop()
        if shard_key not in self.trade_service.known_shard_keys():
            return None
        owners = [engine for engine in self.engines.values() if engine._shard_key == shard_key]
        if (
            len(owners) != 1
            or owners[0].resolution_scope != scope
            or owners[0].mode != ExecutionModeEnum.LIVE
            or self._resolve_checkpoint_wallet(shard_key) != key.wallet_public_id
        ):
            return None
        repository = cast(SQLAlchemyRepository, self.repository)
        commands, ambiguous = await repository.get_command_shard_keys_by_client_order_ids(
            [key.client_order_id]
        )
        command = commands.get(key.client_order_id)
        if key.client_order_id in ambiguous or (
            command is not None
            and (command[0], canonical_wallet(command[1])) != (shard_key, key.wallet_public_id)
        ):
            return None
        return shard_key

    def _booked_fill_row(
        self, engine: TradingEngineService, fill: ExecutionData
    ) -> BookedFillInsertRow | None:
        """Build the durable dedupe row for a live fill, keyed by its venue execution id."""
        if self.order_resolution is None or engine.mode != ExecutionModeEnum.LIVE:
            return None
        return {
            "wallet_public_id": engine.wallet_public_id or "",
            "exchange": str(engine.exchange),
            "client_order_id": fill.client_order_id,
            "exec_key": fill.trade_id or "",
            "quantity": fill.last_size,
            "shard_key": engine._shard_key,
            "booked_at": datetime.now(UTC),
        }

    async def _admit_live_booking(
        self, engine: TradingEngineService, fill: ExecutionData, venue_event: VenueEventRow
    ) -> tuple[bool, BookedFillInsertRow | None]:
        """Decide whether a fill may be applied, and the row it will be booked under.

        A live fill without a venue execution id is refused: it could neither
        be deduplicated nor booked without risking a merge. A fill already
        booked under any proven native alias is dropped. A fill for an order
        whose guard was released reopens the guard before it is applied.

        Args:
            engine: The engine holding this fill's wallet and order scope.
            fill: The fill carrying the canonical identifier for engine dedupe.
            venue_event: Scoped fill with its proven native aliases.

        Returns:
            Whether to apply the fill, and its booking row for live fills.

        Raises:
            ValueError: A new receipt conflicts with an alias already used in its shard.
        """
        row = self._booked_fill_row(engine, fill)
        guard = self.order_resolution
        if row is None or guard is None:
            return True, None
        key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
        if not row["exec_key"]:
            await self._refuse_fill_without_exec_id(guard, key, fill)
            return False, None
        aliases = {
            key for key in (row["exec_key"], venue_event["exec_id"], venue_event["trade_id"]) if key
        }
        if await self._fill_durably_booked(guard, row, aliases):
            logger.info(
                "ZMQTrader: Durably booked fill ignored - {} trade_id={} {}",
                fill.client_order_id,
                fill.trade_id,
                fill.instrument,
            )
            return False, None
        try:
            if not self._live_booking_scope_available(row):
                return False, None
            witness = await self._find_live_fill_witness(venue_event, aliases)
            if self._fill_scope_diverged(row["shard_key"]):
                return False, None
            if witness is None or self._pending_fill_alias_conflicts(row, aliases):
                raise ValueError(f"live fill aliases conflict for order {key.client_order_id}")
            cached_alias = not aliases.isdisjoint(
                engine.seen_exec_ids
            ) or self.trade_service.has_seen_fill_alias(venue_event)
            recovered_watermark = self._recovered_venue_event_watermarks.get(row["shard_key"], 0)
            if cached_alias or witness["id"] <= recovered_watermark:
                if await self._prove_legacy_fill_consumed(witness, aliases):
                    return False, None
                raise ValueError(f"live fill aliases conflict for order {key.client_order_id}")
            await guard.reopen_after_late_fill(key)
        except Exception:
            self._recovery_certification_failed = True
            raise
        return True, row

    def _live_booking_scope_available(self, row: BookedFillInsertRow) -> bool:
        """Hold local divergence separately from a failed boot recovery."""
        if self._fill_scope_diverged(row["shard_key"]):
            return False
        if self._refuse_failed_recovery_shard(row["shard_key"]):
            raise ValueError(f"unverified live fill checkpoint for order {row['client_order_id']}")
        return True

    def _pending_fill_alias_conflicts(self, row: BookedFillInsertRow, aliases: set[str]) -> bool:
        """Check for a pending alias belonging to another order in the same scope."""
        wallet = canonical_wallet(row["wallet_public_id"])
        return any(
            canonical_wallet(other["wallet_public_id"]) == wallet
            and other["exchange"] == row["exchange"]
            and other["client_order_id"] != row["client_order_id"]
            and other["exec_key"] in aliases
            for other in self._unbooked_fills.get(row["shard_key"], [])
        )

    async def _find_live_fill_witness(
        self, event: VenueEventRow, aliases: set[str]
    ) -> VenueEventRow | None:
        """Prove that both native aliases belong to exactly one durable fill.

        The executor commits the observation before publishing it. Read every
        row touching either alias, including other orders and observations
        beyond the current checkpoint, before admitting any new booking.

        Returns:
            The earliest immutable witness, or None for absent or conflicting evidence.
        """
        repository = cast(SQLAlchemyRepository, self.repository)
        wallet = canonical_wallet(event["wallet_public_id"] or "")
        events = await repository.get_live_fill_venue_events_touching_aliases(
            event["shard_key"], aliases, wallet
        )
        scope = (wallet, event["exchange"], event["instrument"], event["mode"])
        witnesses: list[VenueEventRow] = []
        for candidate in events:
            owner = canonical_wallet(candidate["wallet_public_id"] or "")
            if (owner, candidate["exchange"], candidate["instrument"], candidate["mode"]) != scope:
                return None
            witnesses.append({**candidate, "wallet_public_id": owner})
        try:
            witness = resolve_live_fill_event({**event, "wallet_public_id": wallet}, witnesses)
        except ValueError:
            return None
        if witness is None or set(fill_aliases(witness)) != aliases:
            return None
        return witness

    async def _prove_legacy_fill_consumed(self, witness: VenueEventRow, aliases: set[str]) -> bool:
        """Require a persisted alias and watermark before dropping a legacy replay."""
        repository = cast(SQLAlchemyRepository, self.repository)
        checkpoint = await repository.get_checkpoint(witness["shard_key"], as_of=None)
        if checkpoint is None or (checkpoint["last_venue_event_id"] or 0) < witness["id"]:
            return False
        wallet = canonical_wallet(checkpoint.get("wallet_public_id") or "")
        if not wallet or wallet != canonical_wallet(witness["wallet_public_id"] or ""):
            return False
        seen = json.loads(checkpoint["seen_exec_ids"] or "[]")
        return (
            isinstance(seen, list)
            and all(isinstance(alias, str) for alias in seen)
            and not aliases.isdisjoint(seen)
        )

    @staticmethod
    def _unbookable_guard_row(key: GuardKey, fill: ExecutionData) -> OrderResolutionGuardInsertRow:
        """Build a guard row whose quantity stays finite even for corrupt fill payloads."""
        quantity = float(fill.size) if cumulative_fill_size_is_usable(fill.size) else 0.0
        return {
            "wallet_public_id": key.wallet_public_id,
            "exchange": key.exchange,
            "client_order_id": key.client_order_id,
            "instrument": fill.instrument,
            "side": fill.side,
            "quantity": quantity,
            "opened_at": datetime.now(UTC),
        }

    @staticmethod
    def _event_recovery_anchors(
        events: Sequence[VenueEventRow], fallback: datetime
    ) -> tuple[datetime, ...]:
        """Return sorted unique fill observation timestamps for historical symbol lookup."""
        fill_times = sorted(
            {
                event.get("venue_timestamp") or event["received_at"]
                for event in events
                if event.get("event_type") == "fill_observed"
            }
        )
        return tuple(fill_times) if fill_times else (fallback,)

    @classmethod
    def _event_recovery_anchor(
        cls, events: Sequence[VenueEventRow], fallback: datetime
    ) -> datetime:
        """Resolve the earliest fill observation timestamp for historical symbol lookup."""
        return cls._event_recovery_anchors(events, fallback)[0]

    async def _refuse_fill_without_exec_id(
        self,
        guard: OrderResolutionGuard,
        key: GuardKey,
        fill: ExecutionData,
        *,
        refused_fill: RefusedFillEvidence | None = None,
    ) -> None:
        """Refuse a live fill without a venue execution id, hold its guard and alert."""
        logger.error(
            "ZMQTrader: live fill for {} ({} {}@{} on {} {} wallet {}) has no venue "
            "execution id. Holding the order and withholding this position projection "
            "until snapper order-resolution-reset",
            fill.client_order_id,
            fill.side,
            fill.last_size,
            fill.last_price,
            key.exchange,
            fill.instrument,
            key.wallet_public_id,
        )
        try:
            await guard.park_unbookable_fill(
                self._unbookable_guard_row(key, fill), refused_fill=refused_fill
            )
        except Exception:
            self._recovery_certification_failed = True
            raise

    async def _park_unusable_fill_guard(
        self,
        guard: OrderResolutionGuard,
        key: GuardKey,
        fill: ExecutionData,
        *,
        refused_fill: RefusedFillEvidence | None = None,
    ) -> None:
        """Persist a review hold for a live fill carrying unusable amounts."""
        try:
            await guard.park_unusable_fill(
                self._unbookable_guard_row(key, fill), refused_fill=refused_fill
            )
        except Exception:
            self._recovery_certification_failed = True
            raise

    async def _fill_durably_booked(
        self, guard: OrderResolutionGuard, row: BookedFillInsertRow, aliases: set[str]
    ) -> bool:
        """Return whether a fill was already booked, in memory or durably.

        Raises:
            Exception: A failed dedupe read refuses the fill and quarantines
                the projection rather than risk a second booking.
        """
        pending = self._unbooked_fills.get(row["shard_key"], [])
        if any(_same_execution(row, other, aliases) for other in pending):
            return True
        try:
            key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
            return not aliases.isdisjoint(await guard.booked_exec_keys(key))
        except Exception:
            self._recovery_certification_failed = True
            raise

    def _refuse_duplicate_booking(
        self, shard_key: str, booked: Sequence[BookedFillInsertRow]
    ) -> None:
        """Fail closed when the unique key rejects a second booking of a fill.

        The checkpoint is not written, the fills stay pending so no later
        checkpoint can persist the duplicate, and the projection is no longer
        certified.
        """
        self._recovery_certification_failed = True
        logger.critical(
            "TraderCoordinator: checkpoint for {} refused: fill(s) {} already booked; the "
            "projection holds a duplicate and is no longer certified",
            shard_key,
            sorted(row["exec_key"] for row in booked),
        )

    def _note_fills_booked(self, shard_key: str, booked: Sequence[BookedFillInsertRow]) -> None:
        """Drop the committed fills from the pending list and count them as booked."""
        if not booked:
            return
        remaining = [row for row in self._unbooked_fills.get(shard_key, []) if row not in booked]
        if remaining:
            self._unbooked_fills[shard_key] = remaining
        else:
            self._unbooked_fills.pop(shard_key, None)
        guard = self.order_resolution
        if guard is not None:
            for row in booked:
                guard.note_booked(row["client_order_id"], row["quantity"])

    async def _resolve_order_guard(self, client_order_id: str) -> None:
        """Offer an order's guard to proof; a failure leaves it for the sweep."""
        guard = self.order_resolution
        if guard is None:
            return
        try:
            await guard.resolve(client_order_id)
        except Exception:
            logger.exception(
                "ZMQTrader: order resolution proof failed for {}; the sweep retries",
                client_order_id,
            )

    async def _hold_contradicted_acceptance(self, order_status: OrderData) -> None:
        """Hold a rejected order's guard before an ACCEPTED for it can re-arm the engine.

        Raises:
            Exception: A failed write refuses the acceptance frame rather than
                re-arm an order outside its guard.
        """
        guard = self.order_resolution
        if guard is None or not order_status.wallet_public_id:
            return
        key = GuardKey(
            order_status.wallet_public_id, str(order_status.exchange), order_status.client_order_id
        )
        await guard.contradict_if_rejected(key)

    def _create_order_resolution_task(self) -> asyncio.Task[None] | None:
        """Start the guard sweep when a guard is wired.

        Returns:
            The sweep task, or None without a guard.
        """
        guard = self.order_resolution
        if guard is None:
            return None
        return asyncio.create_task(_sweep_order_resolution(guard))

    async def _handle_execution_status(
        self, engine: TradingEngineService, fill: ExecutionData
    ) -> None:
        """Close matching intent on a status-only terminal without fabricating a fill.

        The executor can publish the already reported cumulative with no
        quantity or fee delta. This carries no new booking or fill watermark.
        Only durable evidence can release the order's resolution guard.
        """
        if fill.status != FillStatusEnum.FILLED or (engine.exchange, engine.instrument) != (
            fill.exchange,
            fill.instrument,
        ):
            return
        client_id = fill.client_order_id
        self._retire_rearmable_cid(client_id)
        cleared = engine.clear_pending_intent(client_id)
        shard_key = engine._shard_key
        if shard_key in self.trade_service.known_shard_keys():
            command = self.trade_service.get_command_state(shard_key)
            if command.in_flight and (
                command.client_order_id == client_id
                or (cleared and command.client_order_id is None)
            ):
                terminal = self._live_fill_event(fill, engine)
                terminal["id"] = self.trade_service.next_synthetic_event_id(shard_key)
                terminal["event_type"] = "order_terminal"
                self.trade_service.apply_venue_event(terminal)
                await self._commit_checkpoint(shard_key)
        await self._project_paired_execution_leg_terminal(
            self._paired_leg_terminal_scope(fill, engine=engine),
            PairedExecutionLegStatusEnum.FILLED.value,
            fill.exchange_order_id,
        )
        await self._resolve_order_guard(client_id)

    async def _handle_execution_fill(self, topic: str, fill: ExecutionData) -> None:
        """Handle execution fill event from ZMQ.

        Finds the matching engine and applies the fill using delta semantics.
        Duplicate fills are silently dropped via idempotency guard.

        Args:
            topic: ZMQ topic (e.g., "orders.events.kraken.BTC-USD.executed").
            fill: Parsed execution fill data.
        """
        parsed = parse_order_event_topic(topic)
        if parsed is None:
            logger.debug(f"ZMQTrader: Ignoring malformed fill topic: {topic}")
            return
        if fill.exchange != parsed.exchange or fill.instrument != parsed.instrument:
            logger.warning(
                f"ZMQTrader: Invariant violation - topic '{parsed.exchange}/{parsed.instrument}' "
                f"!= payload '{fill.exchange}/{fill.instrument}'"
            )
            return
        engine = self._find_engine_for_fill(fill)
        if engine is None:
            self._quarantine_unowned_fill(fill)
            return
        if fill.last_size == 0 and fill.fee == 0 and cumulative_fill_size_is_usable(fill.size):
            if self._fill_scope_diverged(engine._shard_key):
                if fill.status == FillStatusEnum.FILLED:
                    await self._project_paired_execution_leg_terminal(
                        self._paired_leg_terminal_scope(fill, engine=engine),
                        PairedExecutionLegStatusEnum.FILLED.value,
                        fill.exchange_order_id,
                    )
                return
            await self._handle_execution_status(engine, fill)
            return
        await self._process_owned_fill(parsed.exchange, fill, engine)

    def _fill_scope_diverged(self, shard_key: str) -> bool:
        """Hold every strategy sharing a diverged recovery scope until recovery resets."""
        diverged = getattr(self, "_diverged_live_fill_shards", ())
        if shard_key in diverged:
            return True
        parsed = parse_shard_key(shard_key)
        return parsed is not None and any(
            other is not None and other[:4] == parsed[:4]
            for other in map(parse_shard_key, diverged)
        )

    async def _process_owned_fill(
        self, exchange: str, fill: ExecutionData, engine: TradingEngineService
    ) -> None:
        """Resolve, admit, apply, and shadow-fold one live fill on an owned healthy shard."""
        venue_event = await self._prepare_live_fill_event(fill, engine)
        if venue_event is None:
            return
        if self._fill_scope_diverged(engine._shard_key):
            await self._project_quarantined_delivery(fill, venue_event)
            return
        engine_fill = await self._engine_fill_with_durable_alias(fill, engine, venue_event)
        admitted, booked_fill = await self._admit_live_booking(engine, engine_fill, venue_event)
        if fill.status == FillStatusEnum.FILLED:
            self._retire_rearmable_cid(fill.client_order_id)
        if admitted:
            await self._resolve_contract_fill_units([venue_event])
            await self._resolve_spot_fill_financing([venue_event])
        if self._fill_scope_diverged(engine._shard_key):
            await self._project_held_fill(fill, venue_event)
            return
        if not admitted:
            return
        before, _ = spot_pool_before_fill(
            engine.exchange,
            engine.position_qty,
            engine.pool_spot_financing,
            venue_event.get("spot_financing"),
        )
        applied = await self._apply_live_fill(fill, engine_fill, engine, venue_event)
        if applied is None:
            return
        if applied:
            await self._record_applied_fill(fill, engine, venue_event, booked_fill, before)
        else:
            logger.info(
                f"ZMQTrader: Duplicate fill ignored - {fill.client_order_id} "
                f"trade_id={fill.trade_id} {fill.instrument} on {exchange}"
            )

    async def _project_quarantined_delivery(
        self, fill: ExecutionData, event: VenueEventRow
    ) -> None:
        """Project only a matching durable delivery, even if a sibling strategy is held."""
        try:
            durable = await self._durable_order_fill(event)
        except ValueError as exc:
            logger.error("Unproven paired fill on held shard {}: {}", event["shard_key"], exc)
            return
        if durable is not None:
            await self._project_paired_execution_leg_fill(fill, durable)

    async def _project_held_fill(self, fill: ExecutionData, event: VenueEventRow) -> None:
        """Keep paired exposure visible during quarantine without advancing the checkpoint.

        A publication with no durable native alias cannot establish leg progress.
        For proven aliases the leg projection guards its own cumulative quantity
        against duplicate and out-of-order delivery.
        """
        if event["exec_id"] or event["trade_id"]:
            await self._project_paired_execution_leg_fill(fill, event)

    async def _record_applied_fill(
        self,
        fill: ExecutionData,
        engine: TradingEngineService,
        venue_event: VenueEventRow,
        booked_fill: BookedFillInsertRow | None,
        before: float,
    ) -> None:
        """Record an engine-applied fill, fold it synchronously, and resolve its guard if healthy."""
        if booked_fill is not None:
            self._unbooked_fills.setdefault(engine._shard_key, []).append(booked_fill)
        logger.info(
            f"ZMQTrader: Fill applied - {fill.client_order_id} "
            f"{fill.side} {fill.last_size}@{fill.last_price} "
            f"{fill.instrument} on {engine.exchange} "
            f"(pos={engine.position_qty:.6f}, status={fill.status})"
        )
        await self._sync_fill_to_trade_service(fill, engine, venue_event, before)
        if not self._refuse_failed_recovery_shard(engine._shard_key):
            await self._resolve_order_guard(fill.client_order_id)

    def _parse_valid_order_status_topic(
        self, topic: str, order_status: OrderData
    ) -> ParsedOrderTopic | None:
        """Parse and validate an order-status topic against its payload."""
        parsed = parse_order_event_topic(topic)
        if parsed is None:
            logger.debug(f"ZMQTrader: Ignoring malformed order status topic: {topic}")
            return None
        if order_status.exchange != parsed.exchange or order_status.instrument != parsed.instrument:
            logger.warning(
                f"ZMQTrader: Invariant violation - topic '{parsed.exchange}/{parsed.instrument}' "
                f"!= payload '{order_status.exchange}/{order_status.instrument}'"
            )
            return None
        if order_status.status != parsed.suffix:
            logger.warning(
                f"ZMQTrader: Invariant violation - topic suffix '{parsed.suffix}' "
                f"!= payload status '{order_status.status}', dropping message"
            )
            return None
        return parsed

    def _clear_rejected_order_intent(
        self, parsed: ParsedOrderTopic, order_status: OrderData
    ) -> None:
        """Clear in-flight intent for a rejected submit status."""
        if order_status.client_order_id in self._rearm_retired_cids:
            return
        for engine in self.engines.values():
            if engine.clear_pending_intent(order_status.client_order_id):
                logger.info(
                    f"ZMQTrader: Cleared in-flight for rejected order "
                    f"{order_status.client_order_id} on {parsed.exchange}"
                )
                break

    def _mark_unknown_order_intent(self, parsed: ParsedOrderTopic, order_status: OrderData) -> None:
        """Mark in-flight intent as unknown after an ambiguous submit."""
        for engine in self.engines.values():
            if engine.mark_pending_unknown(order_status.client_order_id):
                logger.warning(
                    f"ZMQTrader: Order {order_status.client_order_id} submit state "
                    f"UNKNOWN on {parsed.exchange} — engine guard held, no "
                    f"re-emission until venue verification resolves"
                )
                break

    def _clear_unknown_order_intent(
        self, parsed: ParsedOrderTopic, order_status: OrderData
    ) -> None:
        """Clear UNKNOWN state after the order resolves to accepted."""
        for engine in self.engines.values():
            if engine.clear_pending_unknown(order_status.client_order_id):
                logger.info(
                    f"ZMQTrader: Order {order_status.client_order_id} resolved from "
                    f"UNKNOWN to accepted on {parsed.exchange}"
                )
                break

    def _rearm_adopted_order_intent(
        self, parsed: ParsedOrderTopic, order_status: OrderData
    ) -> bool:
        """Re-arm a released engine's guard for a venue-live adopted order (#155).

        The executor's adoption paths (ghost adoption, ambiguous-submit
        verification, false-reject heal, startup recovery of a
        venue-verified-open row) publish ACCEPTED with
        ``reason="adopted"``. A RUNNING engine that already released its
        in-flight intent (it consumed the false REJECTED, or the lazy
        timeout valve cleared the guard) would otherwise emit a NEW
        order on the next signal while the adopted one still works the
        book — double exposure.

        Routing mirrors fill routing exactly: exact pending-coid index
        first (engine still tracks the cid), then the wallet-aware scope
        index — a WALLETED frame never falls back to the legacy
        (exchange, instrument) index. Dispositions:

        - no engine in scope: WARN + drop (foreign wallet, or not this
          coordinator's scope; under N>1 the admission gate in
          ``_dispatch_order_event`` already dropped unregistered cids —
          re-arm targets engines that ONCE HELD intent, and those
          coordinators registered the cid at dispatch and never popped
          it on the false reject).
        - registered shard key mismatching the routed engine's shard:
          WARN + skip BEFORE any engine mutation.
        - engine in flight for a DIFFERENT order: WARN + skip (never
          clobber the newer live intent — the inverse failure of the
          bug; documented #155 residual).
        - engine in flight for the SAME order: refresh the in-flight
          window (a live venue observation must not let a near-expired
          valve clear right after adoption).
        - engine released: re-arm with a fresh window and re-register
          the cid->shard mapping via the conflict-dropping helper.

        Returns True only when the frame was honored (re-arm or
        refresh) — the caller SUPPRESSES the TradeService shadow-write
        for every refused/stale adopted frame, because the shard
        command projection tracks the CURRENT command and a stale
        adopted ACCEPTED would overwrite a newer command's identity or
        regress a FILLED projection back to ACCEPTED.

        A cid retired by an honest terminal (FILLED fill,
        cancelled/expired confirm) is refused outright: a late
        duplicate adopted frame (parked retry, recovery republish)
        re-arming a DEAD order's guard would block honest emission
        until the lazy valve clears it.
        """
        cid = order_status.client_order_id
        if cid in self._poisoned_cids():
            logger.warning(
                f"ZMQTrader: refusing to re-arm adopted intent for poisoned "
                f"client_order_id {cid} — a prior owner conflict tombstoned it; its "
                f"engine must not resurrect in-flight state for a corrupt cid"
            )
            return False
        if cid in self._rearm_retired_cids:
            logger.info(
                f"ZMQTrader: adopted frame for {cid} arrived after its honest "
                f"terminal — stale duplicate dropped (no re-arm, no shadow-write)"
            )
            return False
        engine = self._find_engine_by_pending_client_order_id(cid)
        if engine is None:
            engine = self._find_engine_by_scope_values(
                order_status.exchange, order_status.instrument, order_status.wallet_public_id
            )
        if engine is None:
            logger.warning(
                f"ZMQTrader: adopted order {cid} on {parsed.exchange}/"
                f"{order_status.instrument} (wallet={order_status.wallet_public_id!r}) "
                f"has no engine in scope — re-arm dropped"
            )
            return False
        known_shard = self._order_shard_keys.get(cid)
        if known_shard is not None and known_shard != engine._shard_key:
            logger.warning(
                f"ZMQTrader: adopted order {cid} maps to shard {known_shard} but the "
                f"scope-routed engine owns {engine._shard_key} — re-arm skipped before "
                f"any engine mutation"
            )
            return False
        was_in_flight = engine.order_in_flight
        if not engine.rearm_pending_intent(cid):
            logger.warning(
                f"ZMQTrader: adopted order {cid} is live at the venue but engine "
                f"{engine._shard_key} already holds intent for "
                f"{engine.pending_client_order_id} — NOT clobbering the newer order "
                f"(#155 residual: both orders are live; fills of the adopted one "
                f"still book position)"
            )
            return False
        if was_in_flight:
            logger.info(
                f"ZMQTrader: adopted order {cid} confirmed live — refreshed the "
                f"in-flight window on {engine._shard_key}"
            )
            return True
        self._register_order_shard_key(
            cid, engine._shard_key, getattr(engine, "wallet_public_id", "") or ""
        )
        logger.warning(
            f"ZMQTrader: RE-ARMED in-flight intent for adopted order {cid} on "
            f"{engine._shard_key} — the engine had released it (false reject or "
            f"timeout valve) while the order stayed live at the venue"
        )
        return True

    def _retire_rearmable_cid(self, client_order_id: str) -> None:
        """Record an honest terminal so late adopted frames cannot re-arm it.

        Fed by FILLED fills and cancelled/expired confirms — NOT by
        rejections (the false-reject heal is exactly the case the
        re-arm exists for). LRU-bounded like the engine's exec-id
        dedupe; cids are uuid7-unique so retirement never needs
        clearing.
        """
        if not client_order_id:
            return
        self._rearm_retired_cids.setdefault(client_order_id, None)
        while len(self._rearm_retired_cids) > _REARM_RETIRED_CIDS_MAX:
            self._rearm_retired_cids.popitem(last=False)

    @staticmethod
    def _log_order_status(parsed: ParsedOrderTopic, order_status: OrderData) -> None:
        """Log an accepted, rejected, or ordinary order status."""
        if parsed.suffix == "unknown":
            return
        if parsed.suffix == "rejected":
            logger.info(
                f"ZMQTrader: Order status [OrderData] - {order_status.client_order_id} "
                f"{parsed.suffix} (submit rejection) {order_status.instrument} "
                f"on {parsed.exchange}"
            )
            return
        logger.info(
            f"ZMQTrader: Order status - {order_status.client_order_id} {parsed.suffix} "
            f"{order_status.instrument} on {parsed.exchange}"
        )

    async def _handle_order_status(self, topic: str, order_status: OrderData) -> None:
        """Handle order status event from ZMQ.

        Logs order status changes (submitted, accepted, rejected, etc.).
        Performs invariant checks:
        - topic exchange/instrument must match payload
        - topic suffix must match payload status

        For 'rejected' status, the log includes message type to disambiguate
        submit rejection (OrderData) vs cancel/replace rejection
        (OrderEventData). A submit rejection also projects the terminal state
        onto its paired-execution leg so the guard scanner can break
        an armed group whose sibling rejected before filling.

        Args:
            topic: ZMQ topic (e.g., "orders.events.kraken.BTC-USD.accepted").
            order_status: Parsed order status data.
        """
        parsed = self._parse_valid_order_status_topic(topic, order_status)
        if parsed is None:
            return
        suppress_shadow_write = False
        if parsed.suffix == "rejected":
            self._clear_rejected_order_intent(parsed, order_status)
        elif parsed.suffix == "unknown":
            self._mark_unknown_order_intent(parsed, order_status)
        elif parsed.suffix == "accepted":
            await self._hold_contradicted_acceptance(order_status)
            self._clear_unknown_order_intent(parsed, order_status)
            if order_status.reason == ORDER_STATUS_REASON_ADOPTED:
                suppress_shadow_write = not self._rearm_adopted_order_intent(parsed, order_status)
        self._log_order_status(parsed, order_status)
        if not suppress_shadow_write:
            self._sync_status_to_trade_service(order_status, parsed)
        if parsed.suffix == "rejected":
            await self._project_paired_execution_leg_terminal(
                self._paired_leg_terminal_scope(order_status),
                PairedExecutionLegStatusEnum.REJECTED.value,
                order_status.exchange_order_id,
            )
            await self._resolve_order_guard(order_status.client_order_id)

    async def _handle_order_event(self, topic: str, order_event: OrderEventData) -> None:
        """Handle lightweight order event from ZMQ (cancel/replace confirmations).

        Logs cancel/replace event confirmations (cancelled, replaced, rejected).
        Performs invariant checks (all are hard drops on violation):
        - topic exchange/instrument must match payload
        - topic suffix must match payload event

        For 'rejected' event, the log includes message type to disambiguate
        cancel/replace rejection (OrderEventData) vs submit rejection
        (OrderData). A 'cancelled' / 'expired' event projects the terminal
        state onto its paired-execution leg; a 'rejected' event does
        NOT — a rejected cancel/replace leaves the original order live, so the
        leg is not terminal.

        Args:
            topic: ZMQ topic (e.g., "orders.events.kraken.BTC-USD.cancelled").
            order_event: Parsed order event data.
        """
        parsed = parse_order_event_topic(topic)
        if parsed is None:
            logger.debug(f"ZMQTrader: Ignoring malformed order event topic: {topic}")
            return
        if order_event.exchange != parsed.exchange or order_event.instrument != parsed.instrument:
            logger.warning(
                f"ZMQTrader: Invariant violation - topic '{parsed.exchange}/{parsed.instrument}' "
                f"!= payload '{order_event.exchange}/{order_event.instrument}'"
            )
            return
        if order_event.event != parsed.suffix:
            logger.warning(
                f"ZMQTrader: Invariant violation - topic suffix '{parsed.suffix}' "
                f"!= payload event '{order_event.event}', dropping message"
            )
            return
        terminal = parsed.suffix in ("cancelled", "expired")
        route_held = terminal and self._settle_terminal_engine_intent(order_event)
        if parsed.suffix == "rejected":
            logger.info(
                f"ZMQTrader: Order event [OrderEventData] - {order_event.client_order_id} "
                f"{parsed.suffix} (cancel/replace rejection) {order_event.instrument} "
                f"on {parsed.exchange}"
            )
        else:
            logger.info(
                f"ZMQTrader: Order event - {order_event.client_order_id} {parsed.suffix} "
                f"{order_event.instrument} on {parsed.exchange}"
            )
        terminal_scope = self._paired_leg_terminal_scope(order_event) if terminal else None
        self._sync_order_event_to_trade_service(order_event, parsed, route_held=route_held)
        if terminal_scope is not None:
            leg_status = (
                PairedExecutionLegStatusEnum.CANCELLED.value
                if parsed.suffix == "cancelled"
                else PairedExecutionLegStatusEnum.EXPIRED.value
            )
            await self._project_paired_execution_leg_terminal(
                terminal_scope,
                leg_status,
                order_event.exchange_order_id,
            )
            if (
                order_event.exchange != ExchangeEnum.PAPER
                and order_event.wallet_public_id
                and self.order_resolution is not None
                and not self.order_resolution.is_unresolved(order_event.client_order_id)
            ):
                await self.order_resolution.refresh()
            await self._resolve_order_guard(order_event.client_order_id)

    def _settle_terminal_engine_intent(self, event: OrderEventData) -> bool:
        """Release the matching guard or retain its route until the fill is booked."""
        client_id = event.client_order_id
        self._retire_rearmable_cid(client_id)
        retired = self._recent_terminal_route(client_id)
        if retired and covers_fill_quantity(
            retired.reported, event.cumulative_filled_quantity or 0.0
        ):
            return False
        engine = (
            self._find_engine_for_fill(event)
            if event.cumulative_filled_quantity
            else self._find_engine_by_pending_client_order_id(client_id)
        )
        if engine is None:
            return False
        if (
            event.exchange != ExchangeEnum.PAPER
            and engine.hold_terminal_fill(client_id, event.cumulative_filled_quantity) is True
        ):
            if retired:
                self._register_order_shard_key(
                    client_id, engine._shard_key, engine.wallet_public_id
                )
                self._rearm_retired_cids[client_id] = None
            return True
        if engine.clear_pending_intent(client_id):
            logger.info(
                "ZMQTrader: Cleared in-flight for {} order {} on {}",
                event.event,
                client_id,
                event.exchange,
            )
        return False

    def _fold_live_fill_to_shadow(
        self, engine: TradingEngineService, venue_event: VenueEventRow, before: float
    ) -> tuple[float, float, bool] | None:
        """Fold one engine-applied fill into TradeService synchronously and verify agreement."""
        shard_key = engine._shard_key
        old_qty = self.trade_service.get_position(shard_key).position_qty
        shadow_event = cast(
            VenueEventRow,
            {**venue_event, "id": self.trade_service.next_synthetic_event_id(shard_key)},
        )
        was_seen = self.trade_service.has_seen_fill_alias(shadow_event)
        try:
            dust_closed = self.trade_service.close_superseded_spot_dust(shadow_event)
            if not math.isfinite(before) or before != (0.0 if dust_closed else old_qty):
                return None
            self.trade_service.apply_venue_event(shadow_event)
        except Exception as exc:
            logger.warning(
                "ZMQTrader: shadow fold raised for {} on {}: {}",
                venue_event.get("client_order_id"),
                shard_key,
                exc,
            )
            return None
        new_qty = self.trade_service.get_position(shard_key).position_qty
        applied = (
            not was_seen
            and self.trade_service.has_seen_fill_alias(shadow_event)
            and self.trade_service.last_venue_event_id(shard_key) >= shadow_event["id"]
            and math.isfinite(new_qty)
            and new_qty == engine.position_qty
        )
        if not applied:
            return None
        return old_qty, new_qty, dust_closed

    async def _quarantine_diverged_live_fill(
        self,
        engine: TradingEngineService,
        fill: ExecutionData,
        venue_event: VenueEventRow,
    ) -> None:
        """Fail closed on one shard when shadow folding skips or diverges after engine mutation."""
        shard_key = engine._shard_key
        aliases = set(fill_aliases(venue_event))
        wallet = canonical_wallet(engine.wallet_public_id)
        remaining = [
            row
            for row in self._unbooked_fills.get(shard_key, ())
            if not (
                canonical_wallet(row["wallet_public_id"]) == wallet
                and row["exchange"] == engine.exchange
                and row["client_order_id"] == fill.client_order_id
                and row["exec_key"] in aliases
            )
        ]
        if remaining:
            self._unbooked_fills[shard_key] = remaining
        else:
            self._unbooked_fills.pop(shard_key, None)
        self._trusted_recovery_shards.discard(shard_key)
        self._diverged_live_fill_shards.add(shard_key)
        await self._record_recovery_shard_failure(
            shard_key,
            durable_wallet_public_id=engine.wallet_public_id or None,
            anchor=fill.executed_at or fill.timestamp,
        )
        logger.critical(
            "ZMQTrader: shadow projection skipped or diverged after engine fill {} "
            "on {} — withholding booking, checkpoint and watermark",
            fill.client_order_id,
            shard_key,
        )

    async def _sync_fill_to_trade_service(
        self,
        fill: ExecutionData,
        engine: TradingEngineService,
        venue_event: VenueEventRow,
        before: float,
    ) -> None:
        """Shadow-write fill to TradeService synchronously and persist checkpoint.

        Uses previously resolved aliases when assigning a private monotonic shadow
        sequence, then folds superseded-dust closure and the fill with no
        ``await`` in between so concurrent expiry/status events cannot outpace
        the shadow watermark. Keeps ``venue_event["id"]`` intact as the durable
        DB witness id for downstream financing and paired-leg projections.

        Args:
            fill: Execution fill data from ZMQ.
            engine: Engine that processed the fill (for shard_key).
            venue_event: Fill economics with contract terms resolved where required.
            before: Engine quantity before application, excluding superseded dust.
        """
        shard_key = engine._shard_key
        folded = self._fold_live_fill_to_shadow(engine, venue_event, before)
        if folded is None:
            await self._quarantine_diverged_live_fill(engine, fill, venue_event)
            await self._project_held_fill(fill, venue_event)
            return
        old_qty, new_qty, dust_closed = folded
        if dust_closed:
            await self._sync_position_cycle_on_fill(engine, old_qty, 0.0, fill)
            old_qty = 0.0
        await self._project_paired_execution_leg_fill(fill, venue_event)
        await self._sync_position_cycle_on_fill(engine, old_qty, new_qty, fill)
        if not self._refuse_failed_recovery_shard(shard_key):
            await self._persist_checkpoint(shard_key, consumed_fill=fill)

    async def _prepare_live_fill_event(
        self, fill: ExecutionData, engine: TradingEngineService
    ) -> VenueEventRow | None:
        """Validate live fill amounts against event-time contract terms before booking."""
        if not fill_scalars_are_usable(
            fill.last_size, fill.last_price, fill.fee
        ) or not cumulative_fill_size_is_usable(fill.size):
            await self._hold_unusable_fill(engine, fill)
            return None
        venue_event = self._live_fill_event(fill, engine)
        if engine.exchange == ExchangeEnum.KRAKEN_FUTURES:
            await self._enrich_futures_multipliers([venue_event])
            if venue_event.get("linear_contract_size") is None:
                await self._hold_unusable_fill(engine, fill, venue_event=venue_event)
                return None
        if not fill_amounts_are_usable(
            fill.last_size,
            fill.last_price,
            fill.fee,
            context=FillUsabilityContext(
                instrument=fill.instrument,
                exchange=fill.exchange,
                side=fill.side,
                fee_asset=fill.fee_asset,
                multiplier=venue_event.get("linear_contract_size"),
            ),
        ):
            await self._hold_unusable_fill(engine, fill, venue_event=venue_event)
            return None
        return venue_event

    async def _lookup_contract_multiplier(self, instrument: str, as_of: datetime) -> Decimal | None:
        """Resolve one Kraken Futures linear contract multiplier at ``as_of``."""
        public_id = await self.repository.get_instrument_public_id_by_symbol(
            native_symbol=instrument, exchange=ExchangeEnum.KRAKEN_FUTURES, as_of=as_of
        )
        spec = (
            await self.repository.get_instrument_spec(public_id, as_of=as_of) if public_id else None
        )
        if not isinstance(spec, dict):
            return None
        return linear_contract_size(
            spec["quantity_unit"], spec.get("contract_payoff_model"), spec["contract_size"]
        )

    async def _enrich_futures_multipliers(self, events: list[VenueEventRow]) -> None:
        """Attach available historical linear contract multipliers before fill validation."""
        for event in events:
            if (
                event.get("exchange") != ExchangeEnum.KRAKEN_FUTURES
                or event.get("event_type") != "fill_observed"
                or event.get("linear_contract_size") is not None
            ):
                continue
            as_of = event.get("venue_timestamp") or event["received_at"]
            multiplier = await self._lookup_contract_multiplier(event["instrument"], as_of)
            if multiplier is not None:
                event["linear_contract_size"] = multiplier

    async def _resolve_contract_fill_units(self, events: list[VenueEventRow]) -> None:
        """Attach linear contract terms effective at each futures fill's venue time."""
        for event in events:
            if (
                event["exchange"] != ExchangeEnum.KRAKEN_FUTURES
                or event["event_type"] != "fill_observed"
                or event.get("linear_contract_size") is not None
            ):
                continue
            as_of = event["venue_timestamp"] or event["received_at"]
            instrument = event["instrument"]
            multiplier = await self._lookup_contract_multiplier(instrument, as_of)
            if multiplier is None:
                raise ValueError(f"Missing linear contract terms for {instrument} at {as_of}")
            event["linear_contract_size"] = multiplier

    async def _hold_fill_shard(self, engine: TradingEngineService, fill: ExecutionData) -> None:
        """Withhold a shard's projection because one of its fills was not booked."""
        self._trusted_recovery_shards.discard(engine._shard_key)
        await self._record_recovery_shard_failure(
            engine._shard_key,
            durable_wallet_public_id=engine.wallet_public_id or None,
            anchor=fill.executed_at or fill.timestamp,
        )

    @staticmethod
    def _refused_fill_evidence(
        fill: ExecutionData, venue_event: VenueEventRow | None
    ) -> RefusedFillEvidence:
        """Capture exact refused live fill identity and scalars for reset receipts."""
        return RefusedFillEvidence(
            public_id=(venue_event.get("public_id") or None) if venue_event is not None else None,
            exec_id=venue_event.get("exec_id") if venue_event is not None else fill.trade_id,
            trade_id=venue_event.get("trade_id") if venue_event is not None else fill.trade_id,
            exchange_order_id=fill.exchange_order_id,
            fill_size=fill.last_size,
            fill_price=fill.last_price,
            fee=fill.fee,
            fee_asset=fill.fee_asset,
            cum_fill_size=fill.size,
        )

    async def _hold_unusable_fill(
        self,
        engine: TradingEngineService,
        fill: ExecutionData,
        *,
        venue_event: VenueEventRow | None = None,
    ) -> None:
        """Refuse a fill whose amounts would corrupt the position, hold its shard and alert.

        The order's resolution guard stays open, because the fill is not booked.
        A live fill without an execution id also gets its durable review hold,
        because recovery does not replay such a row.

        Args:
            engine: Engine that owns the fill.
            fill: Published fill with an unusable size, price or fee.
            venue_event: Enriched live venue event carrying resolved native aliases.
        """
        await self._hold_fill_shard(engine, fill)
        logger.error(
            "ZMQTrader: holding {} for reconciliation: fill {} of order {} has unusable "
            "amounts (size {}, price {}, fee {}) and was not booked",
            engine._shard_key,
            fill.trade_id,
            fill.client_order_id,
            fill.last_size,
            fill.last_price,
            fill.fee,
        )
        guard = self.order_resolution
        row = self._booked_fill_row(engine, fill)
        if guard is None or row is None:
            return
        key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
        refused = self._refused_fill_evidence(fill, venue_event)
        if not row["exec_key"]:
            await self._refuse_fill_without_exec_id(guard, key, fill, refused_fill=refused)
        else:
            await self._park_unusable_fill_guard(guard, key, fill, refused_fill=refused)

    async def _apply_live_fill(
        self,
        fill: ExecutionData,
        engine_fill: ExecutionData,
        engine: TradingEngineService,
        venue_event: VenueEventRow,
    ) -> bool | None:
        """Apply a live fill or hold the shard when financing or amounts are unusable."""
        try:
            shadow_event: VenueEventRow = {
                **venue_event,
                "id": self.trade_service.next_synthetic_event_id(engine._shard_key),
            }
            if not self.trade_service.can_apply_venue_event(shadow_event):
                raise UnusableFillAmountError(
                    f"unusable shadow fill state for {fill.client_order_id}"
                )
            return engine.apply_fill(
                engine_fill,
                contract_size=venue_event.get("linear_contract_size"),
                spot_financing=venue_event.get("spot_financing"),
                venue_payload=venue_event.get("payload_json"),
            )
        except UnusableFillAmountError:
            await self._hold_unusable_fill(engine, fill, venue_event=venue_event)
            return None
        except AmbiguousSpotFinancingError as exc:
            await self._hold_fill_shard(engine, fill)
            logger.error(
                f"ZMQTrader: holding {engine._shard_key} for reconciliation — "
                f"spot fill {fill.client_order_id} can't be booked: {exc}"
            )
            return None

    async def _resolve_checkpoint_pool_spot_financing(
        self,
        context: CheckpointRecoveryContext,
        checkpoint: TradeProjectionCheckpointRow,
    ) -> SpotPoolFinancing | None:
        """Resolve active cash/margin financing behind a non-flat Kraken Spot checkpoint."""
        if (
            context.exchange != ExchangeEnum.KRAKEN
            or abs(checkpoint["position_qty"]) < FLAT_POSITION_TOLERANCE
            or not context.wallet_public_id
            or not isinstance(self.repository, SQLAlchemyRepository)
        ):
            return None
        financing = await self.repository.get_shard_pool_spot_financing(
            context.shard_key,
            context.wallet_public_id,
            since=checkpoint.get("position_opened_at"),
            until_venue_event_id=checkpoint.get("last_venue_event_id"),
        )
        if financing == "conflict":
            raise AmbiguousSpotFinancingError(
                "Kraken Spot checkpoint pool has conflicting cash/margin financing witnesses"
            )
        return financing

    async def _checkpoint_cash_fill_log(
        self,
        context: CheckpointRecoveryContext,
        checkpoint: TradeProjectionCheckpointRow,
        delta_events: list[VenueEventRow],
    ) -> CashFillLog:
        """Derive the cash fills behind a checkpoint from its durable events.

        The checkpoint row doesn't store them. They matter only when a fill
        follows in the delta, so other restores skip the read.
        """
        repository = self.repository
        if (
            context.exchange != ExchangeEnum.KRAKEN
            or not isinstance(repository, SQLAlchemyRepository)
            or not any(event["event_type"] == "fill_observed" for event in delta_events)
        ):
            return UNKNOWN_CASH_FILL_LOG
        watermark = checkpoint["last_venue_event_id"] or 0
        history = [
            event
            for event in await repository.get_venue_events_after(context.shard_key, 0)
            if event["id"] <= watermark
        ]
        history = self._bookable_recovery_events(history)
        await self._resolve_spot_fill_financing(history)
        return self.trade_service.project_fill_state_from_events(history).get(
            "cash_fill_log", UNKNOWN_CASH_FILL_LOG
        )

    async def _restore_checkpoint_trade_service(
        self,
        context: CheckpointRecoveryContext,
        checkpoint: TradeProjectionCheckpointRow,
        delta_events: list[VenueEventRow],
    ) -> bool:
        """Restore checkpoint state and delta events, quarantining ambiguous spot sells."""
        try:
            pool_spot_financing = await self._resolve_checkpoint_pool_spot_financing(
                context,
                checkpoint,
            )
            self._restore_trade_service_from_checkpoint(
                checkpoint,
                context.shard_key,
                delta_events,
                pool_spot_financing=pool_spot_financing,
                cash_fill_log=await self._checkpoint_cash_fill_log(
                    context, checkpoint, delta_events
                ),
            )
        except (AmbiguousSpotFinancingError, UnusableFillAmountError) as exc:
            self.trade_service.reset_shard(context.shard_key)
            self._trusted_recovery_shards.discard(context.shard_key)
            await self._record_checkpoint_failure(
                context.shard_key,
                context.wallet_public_id,
                checkpoint,
                now=context.now,
                events=delta_events,
            )
            logger.warning(
                f"ZMQTrader: checkpoint {context.shard_key} delta refused ({exc}) — "
                f"holding shard for reconciliation"
            )
            return False
        return True

    async def _project_fills_or_quarantine(
        self,
        shard_key: str,
        events: list[VenueEventRow],
        *,
        wallet_public_id: str | None,
        anchor: datetime | CheckpointGapContext | None,
        candidate_anchors: Sequence[datetime] = (),
    ) -> FillProjection | None:
        """Project fill events or hold the shard when financing or amounts are unusable."""
        try:
            return self.trade_service.project_fill_state_from_events(events)
        except (AmbiguousSpotFinancingError, UnusableFillAmountError) as exc:
            if isinstance(anchor, CheckpointGapContext):
                await self._record_checkpoint_failure(
                    shard_key, wallet_public_id, anchor.checkpoint, now=anchor.now, events=events
                )
            else:
                await self._record_recovery_shard_failure(
                    shard_key,
                    durable_wallet_public_id=wallet_public_id,
                    anchor=anchor,
                    candidate_anchors=candidate_anchors,
                )
            logger.warning(
                f"ZMQTrader: {shard_key} fill projection refused ({exc}) — "
                f"holding shard for reconciliation"
            )
            return None

    async def _resolve_spot_fill_financing(self, events: list[VenueEventRow]) -> None:
        """Attach durable scoped cash/margin financing onto every Kraken Spot fill event."""
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        pending = [
            event
            for event in events
            if event["exchange"] == ExchangeEnum.KRAKEN and event["event_type"] == "fill_observed"
        ]
        if not pending:
            return
        financing = await self.repository.get_fill_financing(pending)
        if not isinstance(financing, dict):
            return
        for event in pending:
            event["spot_financing"] = financing.get(event["id"], "unknown")

    async def _engine_fill_with_durable_alias(
        self, fill: ExecutionData, engine: TradingEngineService, venue_event: VenueEventRow
    ) -> ExecutionData:
        """Resolve proven live aliases before engine deduplication and booking.

        Recovery books the native execution identifier when present and falls back
        to the native trade identifier. Use the same order on the live path even
        when the publication already carries an identifier. Keep the original
        publication for the checkpoint's watermark lookup.

        Args:
            fill: Original published fill, whose trade_id carries the venue exec id.
            engine: Engine owning the fill's exact shard and wallet scope.
            venue_event: Scoped observation to enrich for dedupe and shadow writes.

        Returns:
            An engine-only copy with a proven native alias, or the original fill.
        """
        if fill.trade_id and engine.mode != ExecutionModeEnum.LIVE:
            await self._resolve_live_fill_aliases(venue_event)
            return fill
        native_alias = await self._resolve_live_fill_aliases(
            venue_event, park_if_missing=not fill.trade_id and engine.order_resolution is not None
        )
        if native_alias and native_alias != fill.trade_id:
            return fill.model_copy(update={"trade_id": native_alias})
        return fill

    @staticmethod
    def _live_fill_event(fill: ExecutionData, engine: TradingEngineService) -> VenueEventRow:
        """Build the scoped live witness shared by engine and shadow alias resolution.

        Args:
            fill: Original published execution with delta economics.
            engine: Engine owning the fill's shard, mode and wallet scope.

        Returns:
            Shadow venue event retaining the publication's identifiers and economics.
        """
        return {
            "id": int(time.monotonic_ns()),
            "public_id": "",
            "timestamp": datetime.now(UTC),
            "session_id": fill.session_id,
            "sequence_id": fill.sequence_id,
            "event_type": "fill_observed",
            "shard_key": engine._shard_key,
            "command_public_id": None,
            "exchange": fill.exchange,
            "instrument": fill.instrument,
            "mode": engine.mode,
            "exchange_order_id": fill.exchange_order_id,
            "client_order_id": fill.client_order_id,
            "venue_client_id": None,
            "side": fill.side,
            "status": fill.status,
            "fill_price": fill.last_price,
            "fill_size": fill.last_size,
            "cum_fill_size": fill.size,
            "fee": fill.fee,
            "fee_asset": fill.fee_asset,
            "exec_id": None,
            "trade_id": fill.trade_id,
            "error": None,
            "venue_timestamp": fill.executed_at,
            "received_at": datetime.now(UTC),
            "wallet_public_id": fill.wallet_public_id or engine.wallet_public_id,
        }

    async def _durable_order_fill(self, event: VenueEventRow) -> VenueEventRow | None:
        """Find the immutable observation matching an execution within its order scope."""
        repository = cast(SQLAlchemyRepository, self.repository)
        scope = OrderIdentityScope(
            exchange=event["exchange"],
            instrument=event["instrument"],
            mode=event["mode"],
            wallet_public_id=event.get("wallet_public_id") or "",
            destination_shard_key=event["shard_key"],
        )
        events = await repository.get_fill_venue_events_for_order_identity(
            client_order_id=event["client_order_id"] or "",
            wallet_public_id=event.get("wallet_public_id") or "",
            mode=event["mode"],
            exchange=event["exchange"],
            exchange_order_id=scope,
        )
        return resolve_live_fill_event(event, events)

    async def _resolve_live_fill_aliases(
        self, event: VenueEventRow, *, park_if_missing: bool = False
    ) -> str | None:
        """Adopt both native aliases only from a uniquely proven durable live fill.

        Args:
            event: Shadow fill to enrich before TradeService dedup and checkpointing.
            park_if_missing: Let live booking park an id-less execution with no witness.

        Returns:
            The enriched event's preferred native alias, if available.

        Raises:
            ValueError: Durable alias evidence is ambiguous or contradicts the fill.
            Exception: Durable lookup failures quarantine the projection and propagate.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        try:
            durable = await self._durable_order_fill(event)
            if durable is None and not park_if_missing and (event["fill_size"] or 0.0) > 0.0:
                raise ValueError("live execution has no durable fill witness")
        except Exception:
            self._recovery_certification_failed = True
            raise
        if durable is not None:
            event["id"] = durable["id"]
            event["public_id"] = durable.get("public_id") or ""
            event["exec_id"] = durable["exec_id"]
            event["trade_id"] = durable["trade_id"]
            event["payload_json"] = durable.get("payload_json")
        return event["exec_id"] or event["trade_id"]

    def _paired_leg_fill_context(
        self, fill: ExecutionData, venue_event: VenueEventRow
    ) -> tuple[PairedLegOrderScope, VenueEventRow]:
        """Build the order identity scope and local lookup witness for a live fill."""
        exchange = str(venue_event.get("exchange") or fill.exchange)
        instrument = str(venue_event.get("instrument") or fill.instrument)
        mode = str(venue_event.get("mode") or ExecutionModeEnum.LIVE)
        engine = self._find_engine_for_fill(fill)
        wallet = str(
            venue_event.get("wallet_public_id")
            or fill.wallet_public_id
            or (engine.wallet_public_id if engine is not None else "")
        )
        shard_key = str(
            venue_event.get("shard_key")
            or (engine._shard_key if engine is not None else f"{exchange}.{instrument}.{mode}")
        )
        scope = PairedLegOrderScope(
            client_order_id=fill.client_order_id,
            wallet_public_id=wallet,
            exchange=exchange,
            mode=mode,
            instrument=instrument,
        )
        now = datetime.now(UTC)
        candidate: VenueEventRow = {
            "id": 0,
            "public_id": "",
            "timestamp": now,
            "session_id": fill.session_id,
            "sequence_id": fill.sequence_id,
            "event_type": "fill_observed",
            "shard_key": shard_key,
            "command_public_id": None,
            "exchange": exchange,
            "instrument": instrument,
            "mode": mode,
            "exchange_order_id": venue_event.get("exchange_order_id", fill.exchange_order_id),
            "client_order_id": fill.client_order_id,
            "venue_client_id": None,
            "side": str(venue_event.get("side") or fill.side),
            "status": str(venue_event.get("status") or fill.status),
            "fill_price": fill.last_price,
            "fill_size": fill.last_size,
            "cum_fill_size": fill.size,
            "fee": fill.fee,
            "fee_asset": fill.fee_asset,
            "exec_id": venue_event.get("exec_id"),
            "trade_id": venue_event.get("trade_id", fill.trade_id),
            "error": None,
            "venue_timestamp": fill.executed_at,
            "received_at": now,
            "wallet_public_id": wallet,
        }
        return scope, candidate

    async def _resolve_paired_leg_venue_event_id(
        self, candidate_event: VenueEventRow
    ) -> int | None:
        """Resolve the verified durable ``venue_events.id`` for a paired-leg fill."""
        try:
            durable = await self._durable_order_fill(candidate_event)
        except ValueError as exc:
            logger.warning(
                "ZMQTrader: withholding paired-leg watermark for {} on {}: {}",
                candidate_event.get("client_order_id"),
                candidate_event.get("shard_key"),
                exc,
            )
            return None
        if durable is None:
            return None
        return durable["id"]

    async def _project_paired_execution_leg_fill(
        self, fill: ExecutionData, venue_event: VenueEventRow
    ) -> None:
        """Project a live venue fill onto its paired-execution leg, if grouped.

        A fill on the original order of a paired-execution leg sets the leg's
        signed cumulative ``filled_signed_qty`` so the guard scanner sees real
        exposure (activating the durable halt projection + recovery mirror). The
        leg is resolved by ``client_order_id`` within the fill's order scope; a
        non-grouped fill matches no leg and is a no-op. Synthetic in-memory
        event IDs stay strictly local: a leg watermark is persisted only when
        the corresponding durable ``venue_events`` row is resolved and verified.

        When the fill matched no leg directly (``NO_MATCH``) AND the guard is
        enabled, the fill is re-routed to the compensation projection:
        a reduce-only FLATTEN order carries a fresh ``client_order_id`` whose
        command supersedes a leg's original, so its fill lands on that leg's
        ``compensated_signed_qty`` instead. The compensation lookup is gated on
        the feature flag so a non-paired deployment never pays the second query.
        """
        if not cumulative_fill_size_is_usable(fill.size):
            raise UnusableFillAmountError(
                f"unusable cumulative fill size for {fill.client_order_id}"
            )
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        leg_scope, candidate_event = self._paired_leg_fill_context(fill, venue_event)
        durable_event_id = await self._resolve_paired_leg_venue_event_id(candidate_event)
        signed_qty = fill.size if fill.side == TradeSideEnum.BUY else -fill.size
        new_status = (
            PairedExecutionLegStatusEnum.FILLED.value
            if fill.status == FillStatusEnum.FILLED
            else PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value
        )
        result = await self.repository.project_paired_execution_leg_fill(
            leg_scope,
            signed_qty,
            new_status,
            datetime.now(UTC),
            self._tracker.session_id,
            self._tracker.next_sequence(f"paired.fill.{fill.client_order_id}"),
            exchange_order_id=fill.exchange_order_id,
            last_venue_event_id=durable_event_id,
        )
        if (
            result == PairedFillProjection.NO_MATCH
            and _bootstrap_settings.paired_execution_guard_enabled
        ):
            await self.repository.project_paired_execution_compensation_fill(
                leg_scope,
                datetime.now(UTC),
                self._tracker.session_id,
                self._tracker.next_sequence(f"paired.comp.{fill.client_order_id}"),
            )

    def _paired_leg_terminal_mode(
        self,
        frame: ExecutionData | OrderData | OrderEventData,
        engine: TradingEngineService | None = None,
    ) -> str:
        """Derive execution mode for a live paired-leg terminal without widening scope."""
        if engine is not None:
            return str(engine.mode)
        if frame.exchange == ExchangeEnum.PAPER:
            return ExecutionModeEnum.PAPER.value
        if isinstance(frame, OrderData):
            return str(frame.mode)
        mapped = self._order_shard_keys.get(frame.client_order_id)
        parsed = parse_shard_key(mapped) if mapped is not None else None
        if (
            parsed is not None
            and parsed[:2] == (str(frame.exchange), frame.instrument)
            and canonical_wallet(self._order_wallet_map().get(frame.client_order_id, ""))
            == canonical_wallet(frame.wallet_public_id)
        ):
            return parsed[2]
        return ExecutionModeEnum.LIVE.value

    def _paired_leg_terminal_scope(
        self,
        frame: ExecutionData | OrderData | OrderEventData,
        *,
        engine: TradingEngineService | None = None,
    ) -> PairedLegOrderScope:
        """Build the exact order identity scope for a live paired-leg terminal.

        Preserves the incoming frame's ``wallet_public_id`` verbatim so an
        unknown or empty wallet never broadens to match a real wallet's leg or
        flatten command.
        """
        return PairedLegOrderScope(
            client_order_id=frame.client_order_id,
            wallet_public_id=frame.wallet_public_id,
            exchange=str(frame.exchange),
            mode=self._paired_leg_terminal_mode(frame, engine),
            instrument=frame.instrument,
        )

    async def _project_paired_execution_leg_terminal(
        self, target: PairedLegOrderScope, leg_status: str, exchange_order_id: str | None
    ) -> None:
        """Project a venue terminal (reject / cancel / expire) onto its leg, if grouped.

        A submit rejection, cancel or expiry of the original order of a
        paired-execution leg records the terminal ``leg_status`` so the guard
        scanner's ``_sweep_armed`` can break an armed group whose sibling went
        terminal before fully filling. Use the same wallet, exchange, mode,
        instrument and client order ID for both the original and the flatten
        command. An unknown wallet cannot match a named wallet.
        A non-grouped or already-terminal / already-FILLED
        leg is a no-op. ``filled_signed_qty`` is preserved, so a partially-filled
        leg that then cancels keeps its exposure for compensation.
        Skipped without a SQL repository (the paired-execution tables do not
        exist there).

        When the guard is enabled the terminal is ALSO routed to the compensation
        projection: a FLATTEN order's own cancel / expire / reject
        carries the flatten's fresh ``client_order_id`` (matching no leg as an
        original), so it lands via ``supersedes_command_id`` on the leg it was
        flattening — settling that leg to ``flattened`` (residual gone) or back to
        ``filled`` (residual remains because a late original fill grew exposure) so
        the sweep re-flattens. A non-flatten terminal is a harmless ``NO_MATCH``.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        await self.repository.project_paired_execution_leg_terminal(
            target,
            leg_status,
            datetime.now(UTC),
            self._tracker.session_id,
            self._tracker.next_sequence(f"paired.terminal.{target.client_order_id}"),
            exchange_order_id=exchange_order_id,
        )
        if _bootstrap_settings.paired_execution_guard_enabled:
            await self.repository.project_paired_execution_compensation_fill(
                target,
                datetime.now(UTC),
                self._tracker.session_id,
                self._tracker.next_sequence(f"paired.comp.terminal.{target.client_order_id}"),
                flatten_terminal=True,
            )

    async def _sync_position_cycle_on_fill(
        self,
        engine: TradingEngineService,
        old_qty: float,
        new_qty: float,
        fill: ExecutionData,
    ) -> None:
        """Sync the position_cycles DB row for a single shadow-written fill.

        Classifies the transition via
        :meth:`TradeService._detect_cycle_transition` and issues the
        matching repository call, hydrating
        :attr:`ShardState.active_cycle_public_id` and
        :attr:`ShardState.active_cycle_max_qty` on success. TradeService
        itself stays pure — it does not know about position_cycles;
        cache hydration lives on the trader side.

        **Degraded identity**: if ``engine.wallet_public_id`` is falsy
        (recovery path where ``wallet_short`` could not be resolved in
        ``_recover_from_checkpoints``), all cycle writes are skipped
        fail-closed and a warning is logged. Pre-existing orphan open
        cycles may be left unclosed until an operator closes them via
        the position-cycle orphan admin endpoints.

        **Symmetric DB fallback (close/flip/scale_up)**: if the shard
        cache is empty on a non-open transition, the trader re-queries
        ``get_open_position_cycle`` to avoid reusing a stale open row
        from a prior life of the shard. Without this, a degraded
        reconciliation leaves ``active_cycle_public_id=None``; a later
        close is silently skipped; a later open would then hydrate the
        cache to the still-open DB row, mixing two logical cycles into
        one ``public_id``.

        **Idempotency (open)**: ``insert_position_cycle`` is preceded
        by a ``get_open_position_cycle`` check so a restart that
        missed the flat->non-flat transition in memory (but not in
        DB) becomes a cache-hydration no-op instead of a unique index
        violation.

        Args:
            engine: Engine owning the shard; source of wallet/operator
                and shard_key identity.
            old_qty: Signed position quantity before the fill.
            new_qty: Signed position quantity after the fill.
            fill: Execution payload providing timestamps and session
                provenance.
        """
        shard_key = engine._shard_key
        if not engine.wallet_public_id:
            logger.warning(
                "ZMQTrader: position_cycle write skipped (degraded identity) shard={}",
                shard_key,
            )
            return
        transition = TradeService._detect_cycle_transition(old_qty, new_qty)
        if transition is None:
            return
        shard = self.trade_service._get_or_create_shard(shard_key)
        now = datetime.now(UTC)
        if transition == "open":
            await self._sync_open_position_cycle(
                engine=engine,
                shard=shard,
                new_qty=new_qty,
                fill=fill,
                now=now,
            )
            return
        if transition == "close":
            await self._sync_close_position_cycle(
                shard_key=shard_key,
                shard=shard,
                fill=fill,
                now=now,
            )
            return
        if transition == "flip":
            await self._sync_flip_position_cycle(
                engine=engine,
                shard_key=shard_key,
                shard=shard,
                new_qty=new_qty,
                fill=fill,
                now=now,
            )
            return
        await self._sync_scale_up_position_cycle(
            shard_key=shard_key,
            shard=shard,
            new_qty=new_qty,
            fill=fill,
            now=now,
        )

    async def _sync_open_position_cycle(
        self,
        *,
        engine: TradingEngineService,
        shard: ShardState,
        new_qty: float,
        fill: ExecutionData,
        now: datetime,
    ) -> None:
        """Insert or hydrate the open cycle after a flat-to-position transition."""
        shard_key = engine._shard_key
        existing = await self.repository.get_open_position_cycle(shard_key, as_of=now)
        if existing is not None:
            shard.active_cycle_public_id = existing["public_id"]
            shard.active_cycle_max_qty = existing["max_qty"]
            return
        instrument_public_id = await self._lookup_position_cycle_instrument_public_id(
            engine=engine,
            now=now,
        )
        if instrument_public_id is None:
            logger.warning(
                "ZMQTrader: position_cycle open skipped (unresolved instrument) shard={} symbol={}",
                shard_key,
                engine.instrument,
            )
            return
        direction, max_qty = self._describe_position_cycle(new_qty)
        open_row = self._build_position_cycle_insert_row(
            engine=engine,
            instrument_public_id=instrument_public_id,
            direction=direction,
            max_qty=max_qty,
            opened_at=fill.executed_at,
            timestamp=now,
            session_id=fill.session_id,
            sequence_id=fill.sequence_id,
        )
        _id, new_pid = await self.repository.insert_position_cycle(open_row)
        shard.active_cycle_public_id = new_pid
        shard.active_cycle_max_qty = max_qty

    async def _sync_close_position_cycle(
        self,
        *,
        shard_key: str,
        shard: ShardState,
        fill: ExecutionData,
        now: datetime,
    ) -> None:
        """Close the active cycle and clear the in-memory cache."""
        cycle_id = await self._resolve_active_cycle_public_id(
            shard_key=shard_key,
            shard=shard,
            now=now,
            transition="close",
        )
        if cycle_id is None:
            return
        await self._close_position_cycle_and_clear_cache(
            shard=shard,
            cycle_public_id=cycle_id,
            fill=fill,
            now=now,
        )

    async def _sync_flip_position_cycle(
        self,
        *,
        engine: TradingEngineService,
        shard_key: str,
        shard: ShardState,
        new_qty: float,
        fill: ExecutionData,
        now: datetime,
    ) -> None:
        """Flip the active cycle or degrade to close-only when identity is unresolved."""
        cycle_id = await self._resolve_active_cycle_public_id(
            shard_key=shard_key,
            shard=shard,
            now=now,
            transition="flip",
        )
        if cycle_id is None:
            return
        instrument_public_id = await self._lookup_position_cycle_instrument_public_id(
            engine=engine,
            now=now,
        )
        if instrument_public_id is None:
            logger.warning(
                "ZMQTrader: position_cycle flip degraded to close-only "
                "(unresolved instrument) shard={} symbol={} closing cycle={}",
                shard_key,
                engine.instrument,
                cycle_id,
            )
            await self._close_position_cycle_and_clear_cache(
                shard=shard,
                cycle_public_id=cycle_id,
                fill=fill,
                now=now,
            )
            return
        direction, max_qty = self._describe_position_cycle(new_qty)
        new_open_row = self._build_position_cycle_insert_row(
            engine=engine,
            instrument_public_id=instrument_public_id,
            direction=direction,
            max_qty=max_qty,
            opened_at=fill.executed_at,
            timestamp=now,
            session_id=fill.session_id,
            sequence_id=fill.sequence_id,
        )
        _id, new_pid = await self.repository.flip_position_cycle(
            close_cycle_public_id=cycle_id,
            new_open_row=new_open_row,
            bus_time=now,
            session_id=fill.session_id,
            sequence_id=fill.sequence_id,
        )
        shard.active_cycle_public_id = new_pid
        shard.active_cycle_max_qty = max_qty

    async def _sync_scale_up_position_cycle(
        self,
        *,
        shard_key: str,
        shard: ShardState,
        new_qty: float,
        fill: ExecutionData,
        now: datetime,
    ) -> None:
        """Persist max_qty growth for an already-open cycle."""
        cycle_id = await self._resolve_active_cycle_public_id(
            shard_key=shard_key,
            shard=shard,
            now=now,
            transition="scale_up",
            hydrate_cache=True,
        )
        if cycle_id is None:
            return
        _direction, new_max = self._describe_position_cycle(new_qty)
        if new_max <= shard.active_cycle_max_qty:
            return
        await self.repository.update_position_cycle_max_qty(
            cycle_public_id=cycle_id,
            new_max_qty=new_max,
            bus_time=now,
            session_id=fill.session_id,
            sequence_id=fill.sequence_id,
        )
        shard.active_cycle_max_qty = new_max

    async def _lookup_position_cycle_instrument_public_id(
        self,
        *,
        engine: TradingEngineService,
        now: datetime,
    ) -> str | None:
        """Resolve the instrument_public_id used by position_cycle writes."""
        return await self.repository.get_instrument_public_id_by_symbol(
            native_symbol=engine.instrument,
            exchange=str(engine.exchange),
            as_of=now,
        )

    async def _resolve_active_cycle_public_id(
        self,
        *,
        shard_key: str,
        shard: ShardState,
        now: datetime,
        transition: str,
        hydrate_cache: bool = False,
    ) -> str | None:
        """Resolve the active cycle id from cache first, then from the DB."""
        cycle_id = shard.active_cycle_public_id
        if cycle_id is not None:
            return cycle_id
        fallback = await self.repository.get_open_position_cycle(shard_key, as_of=now)
        if fallback is None:
            logger.warning(
                "ZMQTrader: position_cycle {} skipped (no open cycle in cache or DB) shard={}",
                transition,
                shard_key,
            )
            return None
        cycle_id = fallback["public_id"]
        if hydrate_cache:
            shard.active_cycle_public_id = cycle_id
            shard.active_cycle_max_qty = fallback["max_qty"]
        logger.warning(
            "ZMQTrader: position_cycle {} recovered via DB fallback (cache miss) shard={} cycle={}",
            transition,
            shard_key,
            cycle_id,
        )
        return cycle_id

    async def _close_position_cycle_and_clear_cache(
        self,
        *,
        shard: ShardState,
        cycle_public_id: str,
        fill: ExecutionData,
        now: datetime,
    ) -> None:
        """Close the active cycle row and clear the shard cache."""
        await self.repository.close_position_cycle(
            cycle_public_id=cycle_public_id,
            closed_at=fill.executed_at,
            closing_command_public_id=None,
            bus_time=now,
            session_id=fill.session_id,
            sequence_id=fill.sequence_id,
        )
        shard.active_cycle_public_id = None
        shard.active_cycle_max_qty = 0.0

    def _sync_status_to_trade_service(self, order_status: OrderData, parsed: Any) -> None:
        """Shadow-write order status to TradeService.

        Maps ZMQ OrderData status events (submitted, accepted, rejected,
        unknown) to synthetic VenueEventRow and applies to TradeService.
        The map is exhaustive on purpose: an unmapped suffix is skipped
        with a warning rather than defaulted — the previous default of
        ``order_accepted`` would have silently marked a command ACCEPTED
        for any new event type.

        Args:
            order_status: Order status data from ZMQ.
            parsed: Parsed topic with exchange, instrument, suffix.
        """
        mode = (
            ExecutionModeEnum.PAPER
            if parsed.exchange == ExchangeEnum.PAPER
            else ExecutionModeEnum.LIVE
        )
        flat_key = compute_shard_key(
            instrument=parsed.instrument,
            exchange=cast(OrderExchange, parsed.exchange),
            mode=mode,
            wallet_public_id="",
            strategy_tag=None,
        )
        shard_key = self._order_shard_keys.get(order_status.client_order_id, flat_key)
        event_type_map = {
            "accepted": "order_accepted",
            "rejected": "order_rejected",
            "submitted": "order_accepted",
            "unknown": "order_submit_unknown",
        }
        event_type = event_type_map.get(parsed.suffix)
        if event_type is None:
            logger.warning(
                f"ZMQTrader: no venue-event mapping for order status suffix "
                f"'{parsed.suffix}' ({order_status.client_order_id}), skipping shadow-write"
            )
            return
        venue_event: VenueEventRow = {
            "id": self.trade_service.next_synthetic_event_id(shard_key),
            "public_id": "",
            "timestamp": datetime.now(UTC),
            "session_id": order_status.session_id,
            "sequence_id": order_status.sequence_id,
            "event_type": event_type,
            "shard_key": shard_key,
            "command_public_id": None,
            "exchange": order_status.exchange,
            "instrument": order_status.instrument,
            "mode": mode,
            "exchange_order_id": order_status.exchange_order_id,
            "client_order_id": order_status.client_order_id,
            "venue_client_id": None,
            "side": order_status.side,
            "status": parsed.suffix,
            "fill_price": None,
            "fill_size": None,
            "cum_fill_size": None,
            "fee": None,
            "fee_asset": None,
            "exec_id": None,
            "trade_id": None,
            "error": order_status.error,
            "venue_timestamp": None,
            "received_at": datetime.now(UTC),
        }
        self.trade_service.apply_venue_event(venue_event)

    def _sync_order_event_to_trade_service(
        self, order_event: OrderEventData, parsed: Any, *, route_held: bool = False
    ) -> None:
        """Shadow-write order event (cancel/expire) to TradeService.

        Maps ZMQ OrderEventData to synthetic VenueEventRow and applies
        to TradeService for terminal state tracking.

        Args:
            order_event: Order event data from ZMQ.
            parsed: Parsed topic with exchange, instrument, suffix.
            route_held: Whether the engine still needs the route for outstanding fills.
        """
        if parsed.suffix not in ("cancelled", "expired"):
            return
        mode = (
            ExecutionModeEnum.PAPER
            if parsed.exchange == ExchangeEnum.PAPER
            else ExecutionModeEnum.LIVE
        )
        flat_key = compute_shard_key(
            instrument=parsed.instrument,
            exchange=cast(OrderExchange, parsed.exchange),
            mode=mode,
            wallet_public_id="",
            strategy_tag=None,
        )
        shard_key = self._order_shard_keys.get(order_event.client_order_id, flat_key)
        venue_event: VenueEventRow = {
            "id": self.trade_service.next_synthetic_event_id(shard_key),
            "public_id": "",
            "timestamp": datetime.now(UTC),
            "session_id": order_event.session_id,
            "sequence_id": order_event.sequence_id,
            "event_type": "order_terminal",
            "shard_key": shard_key,
            "command_public_id": None,
            "exchange": order_event.exchange,
            "instrument": order_event.instrument,
            "mode": mode,
            "exchange_order_id": order_event.exchange_order_id,
            "client_order_id": order_event.client_order_id,
            "venue_client_id": None,
            "side": None,
            "status": parsed.suffix,
            "fill_price": None,
            "fill_size": None,
            "cum_fill_size": None,
            "fee": None,
            "fee_asset": None,
            "exec_id": None,
            "trade_id": None,
            "error": None,
            "venue_timestamp": None,
            "received_at": datetime.now(UTC),
        }
        self.trade_service.apply_venue_event(venue_event)
        if not route_held:
            if mode == ExecutionModeEnum.LIVE:
                self._retire_weak_order_route(
                    order_event.client_order_id, order_event.cumulative_filled_quantity or 0.0
                )
            else:
                self._forget_terminal_order_route(order_event.client_order_id)

    def _retire_weak_order_route(self, client_id: str, reported: float) -> None:
        """Keep routing for late fills without letting a duplicate restart an expired hold."""
        if client_id in self._order_shard_keys:
            self._rearm_retired_cids[client_id] = _RetiredOrderRoute(
                time.monotonic() + TERMINAL_FILL_TIMEOUT_SECONDS,
                self._order_shard_keys[client_id],
                self._order_wallet_map().get(client_id, ""),
                reported,
            )
            while len(self._rearm_retired_cids) > _REARM_RETIRED_CIDS_MAX:
                self._rearm_retired_cids.popitem(last=False)
        self._forget_terminal_order_route(client_id)

    def _forget_terminal_order_route(self, client_order_id: str) -> None:
        """Retire the terminal order's routing and wallet attribution together."""
        self._order_shard_keys.pop(client_order_id, None)
        self._order_wallet_map().pop(client_order_id, None)

    async def _advance_checkpoint_watermark(
        self,
        repository: SQLAlchemyRepository,
        shard_key: str,
        consumed_fill: ExecutionData | None,
    ) -> None:
        """Given a consumed fill, when checkpointing, then advance its watermark.

        Args:
            repository: SQLAlchemy repository used for the durable fill lookup.
            shard_key: Shard being checkpointed.
            consumed_fill: Fill just consumed by the projection, or ``None``.

        Returns:
            None.

        Raises:
            Exception: Propagates repository lookup failures unchanged.
        """
        if consumed_fill is None:
            return
        resolved_id = await repository.get_consumed_fill_venue_event_id(
            shard_key=shard_key,
            client_order_id=consumed_fill.client_order_id,
            exec_id=consumed_fill.trade_id,
            cum_fill_size=consumed_fill.size,
        )
        if self._refuse_failed_recovery_shard(shard_key):
            return
        if resolved_id is None:
            logger.warning(
                f"TraderCoordinator: could not resolve durable venue event id for "
                f"consumed fill {consumed_fill.client_order_id} on {shard_key}; "
                f"checkpoint watermark left unadvanced"
            )
            return
        self._consumed_venue_event_watermarks[shard_key] = max(
            self._consumed_venue_event_watermarks.get(shard_key, 0),
            resolved_id,
        )

    def _resolve_checkpoint_wallet(self, shard_key: str) -> str:
        """Resolve the shard's FULL wallet UUID for durable writes.

        Precedence: the registered projection identity (engine-sourced,
        stable), then a live engine's own ``wallet_public_id``, then the
        legacy boot-time wallet-short cache. A wallet created after
        boot is invisible to the short cache — resolving from the
        engine keeps its checkpoints and projections truthful instead
        of persisting an empty wallet id that PostgreSQL's native UUID
        column rejects.

        Args:
            shard_key: Shard being checkpointed.

        Returns:
            Full wallet public id, or empty string for legacy
            wallet-less shards.
        """
        identities: dict[str, tuple[str, str, str]] = getattr(self, "_projection_identities", {})
        identity = identities.get(shard_key)
        if identity is not None:
            return identity[2]
        for engine in self.engines.values():
            if getattr(engine, "_shard_key", None) == shard_key:
                wallet = getattr(engine, "wallet_public_id", "") or ""
                if isinstance(wallet, str) and wallet:
                    return wallet
        return self._checkpoint_wallet_public_id(shard_key)

    def _checkpoint_wallet_public_id(self, shard_key: str) -> str:
        """Given a shard key, when checkpointing, then resolve its wallet id.

        Args:
            shard_key: Shard being checkpointed.

        Returns:
            Wallet public id, or an empty string when no wallet short is encoded.

        Raises:
            This helper does not raise directly.
        """
        parsed_shard = self._parse_shard_key(shard_key)
        wallet_short = parsed_shard[3] if parsed_shard else ""
        return self._wallet_short_to_id.get(wallet_short, "") if wallet_short else ""

    def _checkpoint_operator_public_id(self, shard_key: str) -> str | None:
        """Given a shard key, when checkpointing, then resolve its operator id.

        Args:
            shard_key: Shard being checkpointed.

        Returns:
            Operator public id for the matching engine, or ``None``.

        Raises:
            This helper does not raise directly.
        """
        for engine in self.engines.values():
            if engine._shard_key == shard_key:
                return engine.operator_public_id or None
        return None

    def _build_checkpoint_upsert_row(
        self,
        shard_key: str,
        snap: dict[str, float | str | int | datetime | None],
        *,
        now: datetime,
        watermark: int,
        wallet_public_id: str,
        operator_public_id: str | None,
    ) -> CheckpointUpsertRow:
        """Given a checkpoint snapshot, when persisting, then build the row.

        Args:
            shard_key: Shard being checkpointed.
            snap: In-memory trade projection snapshot.
            now: Timestamp captured for this checkpoint write.
            watermark: Consumed venue-event watermark to persist.
            wallet_public_id: Resolved wallet public id.
            operator_public_id: Resolved operator public id, or ``None``.

        Returns:
            Repository upsert row with the same fields as the previous inline dict.

        Raises:
            Exception: Propagates tracker sequencing or type conversion failures unchanged.
        """
        ep = snap["entry_price"]
        oci = snap["open_command_ids"]
        opened_at = snap.get("position_opened_at")
        return {
            "shard_key": shard_key,
            "projection_calc_version": _projection_calc_version(shard_key.partition(".")[0]),
            "wallet_public_id": wallet_public_id,
            "operator_public_id": operator_public_id,
            "position_qty": cast(float, snap["position_qty"]),
            "entry_price": cast(float, ep) if ep is not None else None,
            "position_opened_at": cast(datetime, opened_at) if opened_at is not None else None,
            "cash": cast(float, snap["cash"]),
            "peak_equity": cast(float, snap["peak_equity"]),
            "realized_pnl": cast(float, snap["realized_pnl"]),
            "turnover": cast(float, snap["turnover"]),
            "last_venue_event_id": watermark,
            "last_venue_event_at": now if watermark else None,
            "open_command_ids": cast(str, oci) if oci is not None else None,
            "seen_exec_ids": cast(str, snap["seen_exec_ids"]),
            "checkpoint_at": now,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence(f"checkpoint.{shard_key}"),
            "bus_time": now,
        }

    async def _persist_checkpoint(
        self,
        shard_key: str,
        *,
        consumed_fill: ExecutionData | None = None,
    ) -> None:
        """Write trade projection checkpoint to DB.

        Persists the current shard state for durable recovery. Silent
        no-op if repository is not SQLAlchemyRepository.

        The recovery watermark is bounded to the fills this coordinator has
        actually CONSUMED, never the shard's DB-max venue event. The executor
        commits a ``fill_observed`` venue event BEFORE publishing it, so the
        DB-max can be ahead of what the in-memory snapshot has folded in;
        persisting the DB-max would let recovery skip an unconsumed fill and
        under-apply it. When a fill is checkpointed its durable venue event id
        is resolved and folded into the per-shard consumed watermark (kept on
        the coordinator because the live path applies fills with synthetic ids).
        A conservative (never-over-claiming) watermark is safe because replay
        dedupes already-applied fills.

        A COMMITTED checkpoint additionally triggers the truthful
        position projection for the shard's identity (Phase 2) — both
        the fill and funding callers flow through here, so the trigger
        is centralized on the success path and never fires for a failed
        checkpoint write. Recovery (S3) calls :meth:`_commit_checkpoint`
        directly to refresh checkpoints WITHOUT emitting per-shard
        partial aggregates, then rebuilds each identity once.

        Args:
            shard_key: Shard to checkpoint.
            consumed_fill: The fill just applied to the snapshot when this
                checkpoint follows a fill; its durable venue event id advances
                the consumed watermark. ``None`` for non-fill checkpoints (e.g.
                funding accrual), which must not advance the watermark.
        """
        committed_at = await self._commit_checkpoint(shard_key, consumed_fill=consumed_fill)
        if committed_at is None:
            return
        await self._persist_position_projection(shard_key, now=committed_at)

    async def _commit_checkpoint(
        self,
        shard_key: str,
        *,
        consumed_fill: ExecutionData | None = None,
    ) -> datetime | None:
        """Commit the checkpoint row only, reporting the committed bus time.

        Args:
            shard_key: Shard to checkpoint.
            consumed_fill: Fill advancing the consumed watermark, if any.

        Returns:
            The committed bus time, or None when nothing was written
            (non-repository backend or a swallowed write failure).
        """
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return None
        if self._refuse_failed_recovery_shard(shard_key):
            return None
        snap = self.trade_service.snapshot_for_checkpoint(shard_key)
        now = datetime.now(UTC)
        try:
            await self._advance_checkpoint_watermark(repository, shard_key, consumed_fill)
        except Exception:
            logger.warning(
                f"TraderCoordinator: durable watermark resolution failed for "
                f"{shard_key}; keeping the prior conservative watermark"
            )
        if self._refuse_failed_recovery_shard(shard_key):
            return None
        watermark = self._consumed_venue_event_watermarks.get(shard_key, 0)
        wallet_public_id = self._resolve_checkpoint_wallet(shard_key)
        operator_public_id = self._checkpoint_operator_public_id(shard_key)
        row = self._build_checkpoint_upsert_row(
            shard_key,
            snap,
            now=now,
            watermark=watermark,
            wallet_public_id=wallet_public_id,
            operator_public_id=operator_public_id,
        )
        booked = tuple(self._unbooked_fills.get(shard_key, ()))
        try:
            if booked:
                await repository.upsert_checkpoint(row, booked_fills=booked)
            else:
                await repository.upsert_checkpoint(row)
        except IntegrityError:
            self._refuse_duplicate_booking(shard_key, booked)
            return None
        except Exception:
            logger.exception(f"TraderCoordinator: Failed to persist checkpoint for {shard_key}")
            return None
        self._note_fills_booked(shard_key, booked)
        return now

    async def _resolve_projection_mark(
        self, instrument_public_id: str
    ) -> tuple[float | None, datetime | None]:
        """Read the newest active 1m close for the projection's source identity.

        Args:
            instrument_public_id: Projected instrument, including mapped paper identities.

        Returns:
            Mark and candle evidence time, or a null pair if unavailable.
        """
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return None, None
        try:
            resolution = await repository.resolve_source_instrument_public_id(instrument_public_id)
            if resolution["is_paper"] and not resolution["mapped"]:
                return None, None
            quote = await repository.get_active_latest_1m_candle_price(
                resolution["valuation_public_id"]
            )
        except Exception:
            logger.warning(
                f"TraderCoordinator: mark lookup failed for {instrument_public_id}; "
                f"projecting NULL mark",
            )
            return None, None
        if quote is None:
            return None, None
        return candle_mark(quote["close"], quote["open_at"], datetime.now(UTC)) or (None, None)

    async def _persist_position_projection(self, shard_key: str, *, now: datetime) -> None:
        """Best-effort truthful position write after a COMMITTED checkpoint.

        Runs only from the checkpoint success path (fill and funding
        callers both flow through it), serialized per projection
        identity with the aggregation recomputed under the lock. Every
        failure is logged and swallowed: venue_events stay
        authoritative and the recovery rebuild heals a lost write, so
        the projection must never break the trading path.

        Args:
            shard_key: Shard whose checkpoint just committed.
            now: The committed checkpoint's bus time.
        """
        try:
            identity = self._projection_identities.get(shard_key)
            if identity is None:
                logger.warning(
                    f"TraderCoordinator: position projection skipped for {shard_key}: "
                    f"no registered identity (engine identifiers incomplete)"
                )
                return
            await self._project_identity(identity, now=now)
        except Exception:
            logger.exception(
                f"TraderCoordinator: failed to persist position projection for {shard_key}"
            )

    async def _project_identity(self, identity: tuple[str, str, str], *, now: datetime) -> None:
        """Write one identity's truth behind its guards and lock.

        Shared by the live checkpoint trigger and the recovery rebuild:
        the paper multi-instance refusal and the per-identity
        serialization live HERE so no caller can bypass them.

        Args:
            identity: The (instrument_public_id, mode, wallet_public_id)
                triple being projected.
            now: Bus time of the triggering event.
        """
        ownership = getattr(self, "_ownership", None)
        if identity[1] == "paper" and ownership is not None and ownership.instance_count > 1:
            logger.warning(
                f"TraderCoordinator: position projection skipped for {identity}: "
                f"paper aggregation under coordinator_instance_count > 1 is "
                f"unsupported — competing partial aggregates would corrupt the "
                f"shared identity row"
            )
            return
        lock = self._projection_locks.setdefault(identity, asyncio.Lock())
        async with lock:
            await self._write_position_projection_locked(identity, now=now)

    async def _rebuild_position_projections(self) -> None:
        """One complete truthful-projection pass after recovery.

        Consensus D4: runs AFTER every recovery pass and cycle
        reconciliation. Checkpoints are first refreshed for every
        recovered shard via the checkpoint-only commit helper (shards
        recovered from executions or venue-event gaps may have never
        checkpointed — the refresh makes their state durable WITHOUT
        emitting per-shard partial aggregates), then every identity
        registered by the successfully recreated engines is rebuilt
        exactly once through the same guarded writer as the live path
        (identity is NEVER derived from checkpoints alone — they carry
        no instrument UUID). Pre-existing active rows whose identity
        has no recovered local state are left VISIBLY STALE with a
        warning: absence of state may mean foreign ownership or failed
        recovery, never flatness. Every step is best-effort — recovery
        must complete even when the projection surface is degraded.
        """
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return
        self._recovery_baseline_shards = set(self.trade_service.known_shard_keys())
        if self._recovery_certification_failed:
            self._trusted_recovery_shards.clear()
            logger.warning(
                "TraderCoordinator: skipping position projection rebuild — a recovery "
                "discovery pass failed, recovered state cannot be certified; every "
                "recovered shard (including previously trusted ones) stays "
                "quarantined for the process lifetime"
            )
            return
        now = datetime.now(UTC)
        for shard_key in sorted(self._recovery_baseline_shards):
            if shard_key not in self._trusted_recovery_shards:
                logger.warning(
                    f"TraderCoordinator: checkpoint refresh skipped for uncertified "
                    f"recovered shard {shard_key}"
                )
                continue
            await self._commit_checkpoint(shard_key)
        identities = sorted(set(self._projection_identities.values()))
        for identity in identities:
            try:
                await self._project_identity(identity, now=now)
            except Exception:
                logger.exception(f"TraderCoordinator: projection rebuild failed for {identity}")
        try:
            registered = set(identities)
            stale = [
                row
                for row in await repository.get_active_position_identities()
                if (row[1], row[2], row[3]) not in registered
            ]
            for row in stale:
                logger.warning(
                    f"TraderCoordinator: active position row {row[0]} "
                    f"(instrument {row[1]} {row[2]} wallet {row[3]}) has no "
                    f"recovered local state — left visibly stale (foreign "
                    f"ownership or failed recovery)"
                )
        except Exception:
            logger.warning("TraderCoordinator: stale position-row scan failed after rebuild")
        logger.info(
            f"TraderCoordinator: position projection rebuild complete "
            f"({len(identities)} identities)"
        )

    async def _write_position_projection_locked(
        self, identity: tuple[str, str, str], *, now: datetime
    ) -> None:
        """Aggregate component shards and write one identity's truth.

        Consensus D2 semantics: quantities, realized PnL, and per-shard
        unrealized terms sum via ``math.fsum`` over the DISTINCT
        registered component shards; ``average_price`` is the
        absolute-quantity-weighted VWAP when every non-flat component
        agrees on direction and knows its entry, otherwise honest NULL;
        unrealized PnL requires a usable mark AND every non-flat entry.
        The identity stays active while ANY component is non-flat (a
        net-zero aggregate of opposing shards keeps its row); when all
        components are flat the active row is closed without a
        successor. ``source_venue_event_id`` is the max nonzero DURABLE
        consumed watermark across components — never the in-memory
        synthetic fill ids.

        Component state is FROZEN into immutable snapshots before the
        awaited mark lookup: a fill applied while the mark resolves
        must not produce a row mixing pre-fill quantities with
        post-fill unrealized terms (the fill's own trigger writes the
        newer truth). The non-flat boundary is ``abs(qty) >= 1e-12``,
        the exact complement of TradeService's ``< 1e-12`` zero-snap.
        Components registered without materialized TradeService state
        are refused — absence of state is NOT evidence of flatness.

        Args:
            identity: The (instrument_public_id, mode, wallet_public_id)
                triple being projected.
            now: Bus time of the triggering checkpoint.
        """
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return
        components = self._certified_projection_components(identity)
        if components is None:
            return
        frozen: list[tuple[str, float, float | None, float, int]] = [
            (
                sk,
                pos.position_qty,
                pos.entry_price,
                pos.realized_pnl,
                self._consumed_venue_event_watermarks.get(sk, 0),
            )
            for sk, pos in ((sk, self.trade_service.get_position(sk)) for sk in components)
        ]
        non_flat = [snap for snap in frozen if abs(snap[1]) >= 1e-12]
        instrument_public_id, mode, wallet_public_id = identity
        if not non_flat:
            await repository.close_position_projection(
                instrument_public_id, mode, wallet_public_id, now
            )
            return
        quantity = math.fsum(snap[1] for snap in frozen)
        realized_pnl = math.fsum(snap[3] for snap in frozen)
        directions = {1 if snap[1] > 0 else -1 for snap in non_flat}
        entries_known = all(snap[2] is not None for snap in non_flat)
        average_price: float | None = None
        if len(directions) == 1 and entries_known:
            weight = math.fsum(abs(snap[1]) for snap in non_flat)
            average_price = (
                math.fsum(abs(snap[1]) * cast(float, snap[2]) for snap in non_flat) / weight
            )
        watermark = max((snap[4] for snap in frozen), default=0)
        mark_price, marked_at = await self._resolve_projection_mark(instrument_public_id)
        unrealized_pnl: float | None = None
        if mark_price is not None and entries_known:
            unrealized_pnl = math.fsum(
                snap[1] * (mark_price - cast(float, snap[2])) for snap in non_flat
            )
        row: PositionProjectionUpsertRow = {
            "instrument_public_id": instrument_public_id,
            "mode": mode,
            "wallet_public_id": wallet_public_id,
            "quantity": quantity,
            "average_price": average_price,
            "unrealized_pnl": unrealized_pnl,
            "realized_pnl": realized_pnl,
            "mark_price": mark_price,
            "marked_at": marked_at,
            "source_venue_event_id": watermark or None,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence(
                f"position.{instrument_public_id}.{mode}.{wallet_public_id}"
            ),
            "bus_time": now,
        }
        await repository.upsert_position_projection(row)

    def _has_unbookable_fill(self, identity: tuple[str, str, str], components: list[str]) -> bool:
        """Withhold only the live projection whose wallet and instrument missed a fill."""
        guard = getattr(self, "order_resolution", None)
        if guard is None or identity[1] != ExecutionModeEnum.LIVE:
            return False
        return any(
            guard.has_unbookable_fill((identity[2], parsed[0], parsed[1]))
            for component in components
            if (parsed := parse_shard_key(component)) is not None
        )

    def _certified_projection_components(
        self,
        identity: tuple[str, str, str],
    ) -> list[str] | None:
        """Return materialized component shards only when recovery certified them."""
        if getattr(self, "_recovery_certification_failed", False):
            logger.warning(
                f"TraderCoordinator: position projection refused for {identity}: "
                f"recovery certification failed this boot — the projection surface "
                f"is quarantined for the process lifetime"
            )
            return None
        components = [sk for sk, ident in self._projection_identities.items() if ident == identity]
        if any(
            (parsed[0], parsed[1]) in getattr(self, "_unowned_fill_scopes", set())
            for sk in components
            if (parsed := parse_shard_key(sk)) is not None
        ):
            logger.warning(
                "TraderCoordinator: position projection refused for {}: "
                "an instrument fill has no owning engine",
                identity,
            )
            return None
        if self._has_unbookable_fill(identity, components):
            logger.warning(
                "TraderCoordinator: position projection refused for {}: "
                "a live fill has no venue execution id",
                identity,
            )
            return None
        if identity in getattr(self, "_failed_recovery_identities", set()):
            logger.warning(
                f"TraderCoordinator: position projection skipped for {identity}: "
                f"a candidate of this identity failed recovery — the aggregate "
                f"cannot be certified"
            )
            return None
        failed_prefixes: set[tuple[str, str, str, str]] = getattr(
            self, "_failed_recovery_shard_prefixes", set()
        )
        failed_sibling = self._projection_failed_sibling(components, failed_prefixes)
        if failed_sibling is not None:
            logger.warning(
                f"TraderCoordinator: position projection skipped for {identity}: "
                f"a sibling shard of {failed_sibling} failed recovery before identity "
                f"registration — the aggregate cannot be certified"
            )
            return None
        baseline: set[str] = getattr(self, "_recovery_baseline_shards", set())
        trusted: set[str] = getattr(self, "_trusted_recovery_shards", set())
        uncertified = [sk for sk in components if sk in baseline and sk not in trusted]
        if uncertified:
            logger.warning(
                f"TraderCoordinator: position projection skipped for {identity}: "
                f"recovery-materialized components without positive certification "
                f"{uncertified} — refusing to project uncertain truth"
            )
            return None
        known = self.trade_service.known_shard_keys()
        missing = [sk for sk in components if sk not in known]
        if not components or missing:
            logger.warning(
                f"TraderCoordinator: position projection skipped for {identity}: "
                f"components without materialized state {missing} — refusing to "
                f"fabricate flatness"
            )
            return None
        return components

    def _projection_failed_sibling(
        self,
        components: list[str],
        failed_prefixes: set[tuple[str, str, str, str]],
    ) -> str | None:
        """Return the first component shadowed by an unattributed failed sibling."""
        for shard_key in components:
            parsed = self._parse_shard_key(shard_key)
            if parsed is not None and parsed[:4] in failed_prefixes:
                return shard_key
        return None

    async def stop(self) -> None:
        """Join the owning lifetime and report its cached resource-cleanup result."""
        await self._lifetime.stop(self._cleanup_owned_resources)

    def _cleanup_owned_resources(self) -> BaseException | None:
        """Attempt each local finalizer once after all child tasks have joined.

        Failed contexts and wrappers remain strongly referenced. Native socket
        close can unregister a still-open socket before raising, so retrying
        destroy or calling term after failure could block. Cleanup failure is
        cached by the lifetime; neither implicit retry nor shared disposal occurs.

        Returns:
            The first ordinary cleanup failure, after every finalizer was attempted.
        """
        failure: BaseException | None = None
        for finalizer in (
            self._stop_outbox,
            self._stop_guard_scanner,
            self._destroy_signal_context,
            self._destroy_execution_context,
        ):
            try:
                finalizer()
            except Exception as exc:
                failure = retain_failure(failure, exc, "resource cleanup")
        return failure

    def _stop_outbox(self) -> None:
        """Signal the local outbox after its run task has been joined."""
        if self.outbox is not None:
            self.outbox.stop()
            self.outbox = None

    def _stop_guard_scanner(self) -> None:
        """Signal the local scanner after its run task has been joined."""
        if self.guard_scanner is not None:
            self.guard_scanner.stop()
            self.guard_scanner = None

    def _destroy_signal_context(self) -> None:
        """Release subscribed sockets, including sockets acquired before wrapping."""
        if self.zmq_context is not None:
            self.zmq_context.destroy(linger=0)
            self.zmq_context = None
            self.signal_subscriber = None

    def _destroy_execution_context(self) -> None:
        """Release publishing sockets and clear wrappers only after successful destroy."""
        if self.execution_context is not None:
            self.execution_context.destroy(linger=0)
            self.execution_context = None
            self.execution_publisher = None
            self.msg_publisher = None

    def _setup_trading_components(self) -> None:
        """Initialize trading components.

        Validates that execution publisher is ready. Engines are created
        dynamically when signals arrive.
        """
        if not self.execution_publisher:
            raise RuntimeError(
                "execution_publisher not initialized - call _setup_external_execution first"
            )
        logger.info("ZMQTrader: Engines will be created dynamically from incoming signals")

    async def _ensure_instrument(self, instrument: str, exchange: str) -> None:
        """Ensure instrument exists in database.

        Creates or updates the instrument record with base/quote currencies.
        Resolves Symbol.public_id so the Instrument carries the stable
        symbol identity key. A new paper instrument also gets its source venue.

        Args:
            instrument: Symbol string (e.g., "BTC-USD" or "BTC/USD").
            exchange: Exchange name (lowercase).
        """
        now = datetime.now(UTC)
        symbol_pid = await resolve_symbol_public_id(self.repository, instrument, as_of=now)
        if symbol_pid is None:
            logger.warning(
                f"ZMQTrader: No active Symbol row for {instrument}, skipping instrument upsert"
            )
            return
        source = None
        if exchange == ExchangeEnum.PAPER and isinstance(self.repository, SQLAlchemyRepository):
            source = await new_paper_source(self.repository, symbol_pid)
        await self.repository.ensure_instrument(
            symbol_public_id=symbol_pid,
            exchange=exchange,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence("instruments"),
            timestamp=now,
            source_exchange=source,
        )

    def _setup_external_execution(self) -> None:
        """Set up ZMQ publisher for order execution.

        Connects to the broker XSUB endpoint for publishing order requests.
        """
        self.execution_context = zmq.asyncio.Context()
        raw_pub_socket = self.execution_context.socket(zmq.PUB)
        apply_hwm(raw_pub_socket, sndhwm=HWM_ORDER_FLOW)
        raw_pub_socket.connect(self.settings.zmq_broker_xsub)
        self.execution_publisher = ValidatedPublisher(raw_pub_socket)
        self.msg_publisher = MessagePublisher(self.execution_publisher, self._tracker)
        logger.info(
            f"ZMQTrader: Connected to broker for order publishing: {self.settings.zmq_broker_xsub}"
        )

    def _setup_signal_subscriber(self) -> None:
        """Set up ZMQ subscriber for signals and system events.

        Subscribes to:
        - Signal topics (configurable)
        - system.symbol_aliases (cache invalidation)
        - system.settings (settings updates)
        - orders.events.* (fill notifications and order status updates)
        """
        self.zmq_context = zmq.asyncio.Context()
        raw_sub_socket = self.zmq_context.socket(zmq.SUB)
        apply_hwm(raw_sub_socket, rcvhwm=HWM_ORDER_FLOW)
        broker_addr = _bootstrap_settings.zmq_broker_xpub
        logger.info(f"ZMQTrader: Connecting signal subscriber to broker {broker_addr}")
        raw_sub_socket.connect(broker_addr)
        self.signal_subscriber = ValidatedSubscriber(raw_sub_socket)
        for topic in self.signal_topics:
            logger.info(f"ZMQTrader: Subscribing to {topic}")
            self.signal_subscriber.subscribe(topic)
        logger.info("ZMQTrader: Subscribing to system.symbol_aliases")
        self.signal_subscriber.subscribe("system.symbol_aliases")
        logger.info("ZMQTrader: Subscribing to system.settings")
        self.signal_subscriber.subscribe("system.settings")
        logger.info("ZMQTrader: Subscribing to orders.events. (fills and status updates)")
        self.signal_subscriber.subscribe("orders.events.")
        logger.info("ZMQTrader: Subscribing to system.heartbeats.executor.")
        self.signal_subscriber.subscribe("system.heartbeats.executor.")

    def _setup_trade_services(self) -> None:
        """Initialize trade domain services + outbox dispatcher.

        TradeService is initialized in __init__.
        The durable outbox dispatcher always owns the dispatch path
        when a real SQLAlchemyRepository is wired; the engine writes
        TradeCommand rows and notifies the outbox, which in turn
        publishes on ZMQ. Tests running without a SQL-backed repo
        (e.g. MagicMock) skip outbox construction and the engine's
        in-process ZMQ send path is exercised directly.
        """
        if isinstance(self.repository, SQLAlchemyRepository):
            try:
                configured_ttl = float(self.settings.trade_command_dispatch_ttl_s)
            except AttributeError, TypeError, ValueError:
                configured_ttl = 0.0
            self.outbox = OutboxDispatcher(
                repository=self.repository,
                publish_fn=self._outbox_publish,
                poll_interval=0.05,
                ownership=self._ownership,
                max_scan_rows=self.settings.coordinator_outbox_max_scan_rows,
                dispatch_ttl_s=configured_ttl if configured_ttl > 0 else None,
                expire_fn=self._on_command_expired,
            )
            self.outbox.explain_refusals_with(self._command_refusal)
            logger.info("TraderCoordinator: durable command mode (outbox active)")
        else:
            logger.info("TraderCoordinator: no SQL repo, outbox disabled for tests only")

    def _create_guard_scanner_task(self) -> asyncio.Task[None] | None:
        """Create the paired-execution guard scanner task.

        Returns the started scan-loop task (and stores the scanner on
        ``self.guard_scanner`` so ``stop()`` can halt it), or ``None`` when no
        SQL repository or shard ownership is wired (tests). The interval is
        half the assembly timeout so a stalled group is broken within roughly
        one timeout of its deadline.
        """
        if not isinstance(self.repository, SQLAlchemyRepository) or self._ownership is None:
            return None
        self.guard_scanner = PairedExecutionGuardScanner(
            repository=self.repository,
            ownership=self._ownership,
            trade_service=self.trade_service,
            interval_seconds=max(1.0, _bootstrap_settings.paired_execution_assembly_timeout_s / 2),
            outbox=self.outbox,
        )
        self.guard_scanner.publisher = getattr(self, "msg_publisher", None)
        return asyncio.create_task(self.guard_scanner.run())

    def _create_live_halt_sweeper_task(self) -> asyncio.Task[None] | None:
        """Create the task that repeats the live halt sweep while the latch is set.

        Every trader instance runs one. The writer lock and the per-attempt
        idempotency keys make concurrent sweeps safe.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        return asyncio.create_task(LiveHaltSweeper(self.repository).run())

    def _awaiting_target_stale_threshold_s(self) -> float:
        """Resolve stale awaiting_target threshold with MagicMock-safe default."""
        raw = getattr(self.settings, "awaiting_target_stale_threshold_s", None)
        if (
            isinstance(raw, (int, float))
            and not isinstance(raw, bool)
            and math.isfinite(raw)
            and raw > 0.0
        ):
            return float(raw)
        return DEFAULT_AWAITING_TARGET_STALE_THRESHOLD_S

    def _create_reconciliation_tasks(self) -> Iterator[asyncio.Task[None]]:
        """Yield each reconciliation task immediately to the lifecycle owner.

        The caller must consume incrementally into its protected worker list.
        A later constructor failure cannot conceal tasks already yielded.
        Non-SQL repositories create no reconciliation workers.

        Yields:
            Each newly created exchange reconciliation task in configured order.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        exchanges: list[str] = list(get_args(OrderExchange))
        stale_threshold_s = self._awaiting_target_stale_threshold_s()
        publisher = getattr(self, "msg_publisher", None)
        for exchange_name in exchanges:
            recon = ReconciliationLoop(
                exchange_name=exchange_name,
                repository=self.repository,
                trade_service=self.trade_service,
                interval_seconds=60.0,
                ownership=self._ownership,
                stale_threshold_s=stale_threshold_s,
                msg_publisher=publisher,
                order_resolution=self.order_resolution,
            )
            task = asyncio.create_task(recon.run())
            yield task
        logger.info("TraderCoordinator: reconciliation loops enabled for {}", exchanges)

    async def _on_command_expired(self, cmd: TradeCommandRow) -> None:
        """Release engine intent for a command the outbox expired.

        The command was never published, so no executor event will ever
        arrive for it — without this release the engine's in-flight
        guard (armed at command INSERT) would wedge for its full 60s
        valve per expiry. The outbox runs in-process and routes a synthetic
        ``OrderEventData(event="expired")`` through
        ``_handle_order_event`` — the exact pipeline a venue expiry
        uses: clears ``order_in_flight`` via ``clear_pending_intent``,
        shadow-writes ``order_terminal`` to TradeService, and projects
        the paired-execution leg EXPIRED. A full ``OrderData`` expiry is
        then published for the plan service; its broker echo does not repeat
        the coordinator's local terminal shadow-write.

        Args:
            cmd: The expired TradeCommandRow.
        """
        self._register_order_shard_key(
            cmd["client_order_id"], cmd["shard_key"], cmd.get("wallet_public_id") or ""
        )
        exchange = cast(OrderExchange, cmd["exchange"])
        cause = self._command_refusal(cmd)
        topic = order_event_topic(exchange, cmd["instrument"], OrderEventEnum.EXPIRED)
        event = OrderEventData(
            public_id=cmd["client_order_id"],
            timestamp=datetime.now(UTC),
            session_id=cmd["session_id"],
            sequence_id=cmd["sequence_id"],
            exchange_order_id="",
            client_order_id=cmd["client_order_id"],
            exchange=exchange,
            instrument=cmd["instrument"],
            event=OrderEventEnum.EXPIRED,
            reason=f"expired by outbox dispatch TTL{f': {cause}' if cause else ''}",
            wallet_public_id=cmd.get("wallet_public_id") or "",
            operator_public_id=cmd.get("operator_public_id"),
            user_public_id=cmd.get("user_public_id"),
        )
        await self._handle_order_event(topic, event)
        assert self.msg_publisher is not None
        request = order_request_from_command(cmd)
        status = OrderData(
            public_id=event.public_id,
            timestamp=event.timestamp,
            session_id=event.session_id,
            sequence_id=event.sequence_id,
            exchange_order_id="",
            client_order_id=request.client_order_id,
            exchange=request.exchange,
            instrument=request.instrument,
            mode=request.mode,
            side=request.side,
            status=OrderEventEnum.EXPIRED,
            order_type=request.order_type,
            size=request.quantity,
            filled_size=0.0,
            price=request.price,
            reason=event.reason,
            created_at=cmd["created_at"],
            leverage=request.leverage,
            reduce_only=request.reduce_only,
            post_only=request.post_only,
            wallet_public_id=request.wallet_public_id,
            operator_public_id=request.operator_public_id,
            user_public_id=request.user_public_id,
            plan_public_id=cmd.get("plan_public_id"),
        )
        await self.msg_publisher.send(topic, status)

    async def _ensure_command_engine(self, cmd: TradeCommandRow) -> None:
        """Install the exact command owner before any create can reach the venue.

        Manual and plan commands do not originate from a signal engine. Reuse
        the recovery constructor so dispatch and restart produce identical
        owners, preserving an existing engine's position and pending intent.
        """
        parsed = parse_shard_key(cmd["shard_key"])
        if parsed is None or parsed[:3] != (cmd["exchange"], cmd["instrument"], cmd["mode"]):
            self._recovery_certification_failed = True
            raise RuntimeError("command scope disagrees with its dispatched shard")
        exchange, instrument, mode, _wallet_short, strategy_tag = parsed
        wallet = cmd.get("wallet_public_id") or ""
        expected = compute_shard_key(
            instrument=instrument,
            exchange=cast(OrderExchange, exchange),
            mode=cast(ExecutionMode, mode),
            wallet_public_id=wallet,
            strategy_tag=strategy_tag,
        )
        if expected != cmd["shard_key"]:
            self._recovery_certification_failed = True
            raise RuntimeError("command wallet disagrees with its dispatched shard")
        engine_key = self._build_engine_key(instrument, exchange, strategy_tag or mode, wallet)
        engine = self.engines.get(engine_key)
        if engine is None:
            created = await self._create_engine_for_recovery(
                instrument,
                exchange,
                strategy_tag=strategy_tag,
                wallet_public_id=wallet,
                operator_public_id=cmd.get("operator_public_id") or "",
            )
            engine = self.engines.get(engine_key, created)
        if engine is None:
            raise RuntimeError("no owning engine can be created for command")
        if engine._shard_key != expected or engine.wallet_public_id != wallet:
            self._recovery_certification_failed = True
            raise RuntimeError("command owner conflicts with the registered engine")
        self.engines[engine_key] = engine
        self.last_signal_time.setdefault(engine_key, 0.0)

    @staticmethod
    def _recovery_order_terms(cmd: TradeCommandRow) -> RecoveryOrderTerms:
        """Extract order attributes checked for the recovery-refusal exception.

        Args:
            cmd: Durable trade command row.

        Returns:
            Normalized recovery-refusal order attributes.
        """
        return RecoveryOrderTerms(
            exchange=cmd["exchange"],
            mode=cmd["mode"],
            instrument=cmd["instrument"],
            side=cmd["side"],
            leverage=cmd.get("leverage"),
            reduce_only=bool(cmd.get("reduce_only", False)),
            wallet_public_id=cmd.get("wallet_public_id"),
            command_type=cmd["command_type"],
        )

    @staticmethod
    def _allows_uncertified_cash_spot_sell(
        *,
        exchange: str,
        instrument: str,
        shard_key: str,
        order: RecoveryOrderTerms | None,
    ) -> bool:
        """Return whether ``order`` matches ``shard_key`` and qualifies as a cash Spot sell.

        Args:
            exchange: Effective execution exchange of the order.
            instrument: Native instrument symbol of the order.
            shard_key: Computed shard key of the order.
            order: Optional executable order terms; None fails closed.

        Returns:
            True only when the order matches the shard scope and wallet-proved
            Kraken Spot live cash-sell rules.
        """
        if order is None or order.exchange != exchange or order.instrument != instrument:
            return False
        if not is_wallet_proved_cash_spot_sell(order):
            return False
        parsed = parse_shard_key(shard_key)
        if parsed is None or parsed[:3] != (order.exchange, order.instrument, order.mode):
            return False
        expected = compute_shard_key(
            instrument=order.instrument,
            exchange=cast(OrderExchange, order.exchange),
            mode=cast(ExecutionMode, order.mode),
            wallet_public_id=order.wallet_public_id or "",
            strategy_tag=parsed[4],
        )
        return expected == shard_key

    def _scope_refusal_reason(
        self,
        *,
        exchange: str,
        instrument: str,
        shard_key: str,
        order: RecoveryOrderTerms | None = None,
    ) -> str | None:
        """Return why orders on this scope are refused until a restart, or None.

        Shared by durable outbox error reporting and immediate API/MCP order
        admission so every surface reports the exact same cause.

        Args:
            exchange: Effective execution exchange of the order.
            instrument: Native instrument symbol of the order.
            shard_key: Computed shard key of the order.
            order: Optional order terms enabling the wallet-proved Kraken Spot
                cash-sell exception when all constraints match.

        Returns:
            Plain-language refusal cause, or None when none applies.
        """
        if getattr(
            self, "_recovery_certification_failed", False
        ) and not self._allows_uncertified_cash_spot_sell(
            exchange=exchange,
            instrument=instrument,
            shard_key=shard_key,
            order=order,
        ):
            return (
                "the trader could not verify its recorded positions "
                "and refuses all orders until a restart"
            )
        if (exchange, instrument) in getattr(self, "_unowned_fill_scopes", set()):
            return (
                "a fill on this market could not be assigned, "
                "so the trader refuses its orders until a restart"
            )
        parsed = parse_shard_key(shard_key)
        failed: set[tuple[str, str, str, str]] = getattr(
            self, "_failed_recovery_shard_prefixes", set()
        )
        if parsed is not None and parsed[:4] in failed:
            return (
                "the trader could not verify its recorded position on this market "
                "and refuses its orders until a restart"
            )
        return None

    def _command_refusal(self, cmd: TradeCommandRow) -> str | None:
        """Say why the trader refuses this command until a restart, for the person who reads it.

        The checks are those of :meth:`_assert_command_scope_certified`. A cancel
        is never refused for these local-certification reasons, and a
        wallet-proved Kraken Spot live cash sell bypasses only the global
        recovery-certification refusal while scoped fill and shard refusals
        remain enforced.

        Args:
            cmd: Command that failed or expired.

        Returns:
            The cause, or None when none of these refusals applies.
        """
        if cmd["command_type"] == OrderCommandEnum.CANCEL.value:
            return None
        return self._scope_refusal_reason(
            exchange=cmd["exchange"],
            instrument=cmd["instrument"],
            shard_key=cmd["shard_key"],
            order=self._recovery_order_terms(cmd),
        )

    def _assert_command_scope_certified(self, cmd: TradeCommandRow) -> None:
        """Refuse dispatch against global contradictions or instrument uncertainty."""
        attempt = f"trade command {cmd['public_id']} ({cmd['command_type']})"
        if not self._allows_uncertified_cash_spot_sell(
            exchange=cmd["exchange"],
            instrument=cmd["instrument"],
            shard_key=cmd["shard_key"],
            order=self._recovery_order_terms(cmd),
        ) and self._refuse_uncertified_order_execution(attempt):
            raise RuntimeError("recovery certification failed; order execution refused")
        if self._refuse_unowned_fill_execution(cmd["exchange"], cmd["instrument"]):
            raise RuntimeError("instrument has an unowned fill; order execution refused")
        if self._refuse_failed_recovery_shard(cmd["shard_key"]):
            raise RuntimeError("shard recovery uncertified; order execution refused")

    async def _prepare_command_route(self, cmd: TradeCommandRow) -> None:
        """Establish truthful ownership before publishing a durable command."""
        self._assert_command_scope_certified(cmd)
        if cmd["command_type"] in ("create", OrderCommandEnum.SUBMIT.value):
            await self._ensure_command_engine(cmd)
            if not self._register_order_shard_key(
                cmd["client_order_id"], cmd["shard_key"], cmd.get("wallet_public_id") or ""
            ):
                raise RuntimeError("conflicting command route; order execution refused")
        self._assert_command_scope_certified(cmd)

    async def _outbox_publish(self, cmd: TradeCommandRow) -> None:
        """Publish a trade command from outbox to ZMQ.

        Branches on ``command_type``:

        - ``create`` / ``submit``: publishes an ``OrderRequestData`` to
          the ``.submit`` topic for the exchange executor to place.
        - ``cancel``: publishes an ``OrderCancelData`` to the ``.cancel``
          topic, carrying the original order's ``client_order_id`` and
          ``exchange_order_id``. The venue id is re-hydrated at dispatch
          time from the active Order, create command, or accepted/fill
          evidence so a late venue ACK landing after the REST route
          snapshotted the command row still targets the correct venue order.
          Unresolved targets raise before publication, leaving the durable
          cancel CREATED for a later outbox retry. Cancels remain admissible after recovery
          certification fails because they use durable order identity,
          not uncertified position projections, and remove resting
          exposure. They are part of the repair surface; blocking them
          could trap an order at the venue while the system is unable
          to certify its position.

        The frame carries this coordinator's session and the next number of
        its own topic and wallet. The command row keeps the stamp of whoever
        created it: those numbers also count plans, rejected commands and
        other topics, so on the wire they would look like lost messages.

        Args:
            cmd: TradeCommandRow dict from the outbox dispatcher.
        """
        assert self.msg_publisher is not None
        exchange = cast(OrderExchange, cmd["exchange"])
        command_type = cmd["command_type"]
        if command_type == OrderCommandEnum.CANCEL.value:
            topic = order_command_topic(exchange, cmd["instrument"], OrderCommandEnum.CANCEL)
            resolved_venue_id = cmd.get("exchange_order_id") or ""
            if not resolved_venue_id:
                fresh = await cancel_target_exchange_order_id(
                    cast(CancelTargetIdentityReader, self.repository),
                    cmd["client_order_id"],
                    cmd["exchange"],
                    datetime.now(UTC),
                    scope=cmd,
                )
                if fresh:
                    resolved_venue_id = fresh
            if not resolved_venue_id:
                raise CancelTargetUnresolvedError(
                    f"cancel target venue id unresolved for {cmd['client_order_id']}"
                )
            cancel = OrderCancelData(
                public_id=cmd["client_order_id"],
                timestamp=datetime.now(UTC),
                session_id=self._tracker.session_id,
                sequence_id=self._next_command_sequence(topic, cmd),
                exchange=exchange,
                instrument=cmd["instrument"],
                exchange_order_id=resolved_venue_id,
                client_order_id=cmd["client_order_id"],
                command_public_id=cmd["public_id"],
                wallet_public_id=cmd.get("wallet_public_id") or "",
                operator_public_id=cmd.get("operator_public_id"),
                user_public_id=cmd.get("user_public_id"),
            )
            await self.msg_publisher.send(topic, cancel)
            return
        topic = order_command_topic(exchange, cmd["instrument"], OrderCommandEnum.SUBMIT)
        order = order_request_from_command(cmd)
        await self._prepare_command_route(cmd)
        stamped = order.model_copy(
            update={
                "session_id": self._tracker.session_id,
                "sequence_id": self._next_command_sequence(topic, cmd),
            }
        )
        await self.msg_publisher.send(topic, stamped)

    def _next_command_sequence(self, topic: str, cmd: TradeCommandRow) -> int:
        """Number one published command the way the executor's gap detector counts."""
        wallet_public_id = cmd.get("wallet_public_id") or ""
        return self._tracker.next_sequence(f"outbox.{topic}.{wallet_public_id}")

    async def _funding_accrual_loop(self) -> None:
        """Periodically charge funding/rollover fees to open positions.

        Runs as a coroutine inside the trading loop task list. On each
        iteration: for every engine with a funding-enabled instrument,
        computes missed accrual boundaries since the last applied
        charge, inserts an AccrualLedger row, mutates in-memory state,
        persists a checkpoint, and publishes a ZMQ event.
        """
        while True:
            await asyncio.sleep(_ACCRUAL_POLL_SECONDS)
            try:
                await self._accrue_all_due_boundaries()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.opt(exception=True).warning("Accrual loop iteration failed")

    async def _accrue_all_due_boundaries(self) -> None:
        """Scan all engines and apply any missed accrual boundaries."""
        now = datetime.now(UTC)
        for engine_key, engine in tuple(self.engines.items()):
            if self._refuse_failed_recovery_shard(engine._shard_key):
                continue
            try:
                await self._accrue_engine(engine_key, engine, now)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.opt(exception=True).debug("Accrual check failed for {}", engine_key)

    async def _accrue_engine(
        self, _engine_key: str, engine: TradingEngineService, now: datetime
    ) -> None:
        """Apply pending accrual boundaries for a single engine."""
        instrument_public_id = await self.repository.get_instrument_public_id_by_symbol(
            native_symbol=engine.instrument,
            exchange=engine.exchange,
            as_of=now,
        )
        if instrument_public_id is None:
            return
        spec = await self.repository.get_instrument_spec(instrument_public_id, as_of=now)
        if spec is None or spec["funding_type"] is None:
            return
        if self._requires_native_rollover(engine, spec["funding_type"]):
            return
        accrual_type = _FUNDING_TYPE_TO_ACCRUAL_TYPE.get(spec["funding_type"])
        if accrual_type is None:
            return
        position = replace(self.trade_service.get_position(engine._shard_key))
        if position.position_qty == 0 or position.position_opened_at is None:
            return
        if spec["funding_type"] == "spot_margin_rollover" and not await self._position_uses_margin(
            engine, position.position_opened_at
        ):
            return
        frequency_hours = spec["funding_frequency_hours"] or 4
        last_accrual = await self.repository.get_last_accrual(
            instrument_public_id,
            engine.mode,
            accrual_type,
            wallet_public_id=engine.wallet_public_id,
        )
        last_boundary = last_accrual["accrued_at"] if last_accrual else None
        boundaries = _compute_pending_boundaries(
            frequency_hours=frequency_hours,
            position_opened_at=position.position_opened_at,
            last_accrued_at=last_boundary,
            now=now,
        )
        for boundary in boundaries:
            await self._accrue_one_boundary(
                engine=engine,
                instrument_public_id=instrument_public_id,
                spec=spec,
                accrual_type=accrual_type,
                boundary=boundary,
                position=position,
                now=now,
            )

    @staticmethod
    def _requires_native_rollover(engine: TradingEngineService, funding_type: str | None) -> bool:
        """Reserve actual live Kraken spot financing costs for native postings.

        Margin intent and fill-derived exposure cannot prove remaining borrowing.
        Schedule estimates must not enter the authoritative accrual ledger, even
        for a nonzero residual or a position snapshot taken before a close.
        Paper and backtest modelling retain their existing schedule path.
        """
        return (engine.exchange, engine.mode, funding_type) == (
            "kraken",
            "live",
            "spot_margin_rollover",
        )

    async def _position_uses_margin(
        self, engine: TradingEngineService, opened_at: datetime
    ) -> bool:
        """Require durable financing evidence, including for manual orders.

        An instrument's rollover schedule describes margin capability, not
        borrowing by its holder. Unknown or mixed financing cannot authorize
        a charge; default engine configuration is not a position witness.
        """
        repository = cast(SQLAlchemyRepository, self.repository)
        events = await repository.get_venue_events_after(engine._shard_key, 0)
        if not isinstance(events, list):
            return False
        financing = await repository.get_shard_fill_financing(
            engine._shard_key, engine.wallet_public_id, since=opened_at
        )
        if financing != "margin":
            return False
        await self._resolve_spot_fill_financing(events)
        projection = self.trade_service.project_fill_state_from_events(events)
        shard = self.trade_service._get_or_create_shard(engine._shard_key)
        return (
            self._finite_values_match(shard.position.position_qty, projection["position_qty"])
            and self._optional_finite_values_match(
                shard.position.entry_price, projection["entry_price"]
            )
            and opened_at == projection["position_opened_at"]
            and aliases_cover_same_fills(shard.seen_exec_ids, projection["seen_exec_ids"], events)
        )

    async def _accrue_one_boundary(
        self,
        engine: TradingEngineService,
        instrument_public_id: str,
        spec: InstrumentSpecRow,
        accrual_type: Literal["funding", "rollover", "borrow"],
        boundary: datetime,
        position: PositionProjection,
        now: datetime,
    ) -> None:
        """Apply a model boundary only when native postings are not required."""
        funding_type = spec["funding_type"]
        if funding_type is None or self._requires_native_rollover(engine, funding_type):
            return
        direction = "long" if position.position_qty > 0 else "short"
        rate_direction = "both" if funding_type == "perpetual_funding" else direction
        rate_as_of = (
            boundary if funding_type == "perpetual_funding" else position.position_opened_at
        )
        if rate_as_of is None:
            return
        rate_rows = await self.repository.get_funding_rates(
            instrument_public_id=instrument_public_id,
            exchange=engine.exchange,
            rate_type=funding_type,
            direction=rate_direction,
            as_of=rate_as_of,
            range_end=boundary,
        )
        if not rate_rows or self._refuse_failed_recovery_shard(engine._shard_key):
            return
        rate_row = rate_rows[-1]
        charge = _funding_charge(engine.exchange, spec, position, rate_row["rate"])
        if charge is None:
            logger.warning(f"Cannot value funding for {engine._shard_key} without linear terms")
            return
        notional, signed_charge = charge
        row: AccrualLedgerInsertRow = {
            "instrument_public_id": instrument_public_id,
            "mode": engine.mode,
            "accrual_type": accrual_type,
            "accrued_at": boundary,
            "amount": signed_charge,
            "amount_asset": rate_row["notional_asset"],
            "rate": rate_row["rate"],
            "notional": notional,
            "position_quantity_at_accrual": position.position_qty,
            "exchange": engine.exchange,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("accruals"),
            "timestamp": now,
            "wallet_public_id": engine.wallet_public_id,
            "operator_public_id": engine.operator_public_id or None,
        }
        if not await self._persist_funding_accrual(engine._shard_key, row):
            return
        self.trade_service.add_funding_accrual(engine._shard_key, signed_charge)
        engine.portfolio.accrue_funding(engine.instrument, signed_charge)
        await self._persist_checkpoint(engine._shard_key)
        if self.msg_publisher:
            topic = accrual_topic(engine.exchange, engine.instrument, accrual_type)
            envelope = FundingAccrualData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence("accruals"),
                instrument=engine.instrument,
                exchange=engine.exchange,
                mode=engine.mode,
                accrual_type=accrual_type,
                accrued_at=boundary,
                amount=signed_charge,
                amount_asset=rate_row["notional_asset"],
                rate=rate_row["rate"],
                notional=notional,
                position_quantity=position.position_qty,
            )
            await self.msg_publisher.send(topic, envelope)

    async def _persist_funding_accrual(
        self,
        shard_key: str,
        row: AccrualLedgerInsertRow,
    ) -> bool:
        """Insert a model funding accrual without committing against a quarantined scope.

        Uses an explicit session and SAVEPOINT on SQLAlchemy repositories so a
        hold recorded while the flush awaits rolls back before commit.
        """
        if self._refuse_failed_recovery_shard(shard_key):
            return False
        if isinstance(self.repository, SQLAlchemyRepository):
            async with self.repository.session() as session:
                try:
                    await self.repository.insert_accrual(row, session=session)
                except IntegrityError:
                    await session.rollback()
                    return False
                if self._refuse_failed_recovery_shard(shard_key):
                    await session.rollback()
                    return False
                await session.commit()
            return not self._refuse_failed_recovery_shard(shard_key)
        try:
            await self.repository.insert_accrual(row)
        except IntegrityError:
            return False
        return not self._refuse_failed_recovery_shard(shard_key)

    async def _run_trading_loop(self) -> None:
        """Supervise required intake and join every incrementally acquired child."""
        workers: list[asyncio.Task[None]] = []
        self._lifetime.workers = workers
        try:
            for worker in (
                self._listen_signals,
                self._signal_health_monitor,
                self._funding_accrual_loop,
                self._report_recovery_refusals,
            ):
                workers.append(asyncio.create_task(worker()))
            if self.outbox is not None:
                workers.append(asyncio.create_task(self.outbox.run()))
            scanner = self._create_guard_scanner_task()
            if scanner is not None:
                workers.append(scanner)
            sweep = self._create_order_resolution_task()
            if sweep is not None:
                workers.append(sweep)
            sweeper = self._create_live_halt_sweeper_task()
            if sweeper is not None:
                workers.append(sweeper)
            workers.extend(self._create_reconciliation_tasks())
            await supervise_workers(workers)
        except BaseException as primary:
            self._lifetime.joining_workers = True
            try:
                cleanup = asyncio.create_task(cancel_and_join(workers, primary))
                await join_cleanup(cleanup)
            finally:
                raise primary

    async def _listen_signals(self) -> None:
        """Listen for incoming signals and system events.

        Main message processing loop that routes messages based on topic:
        - Signals → _on_signal()
        - Settings → _handle_settings_update()
        - Order events → _handle_execution_fill() or _handle_order_status()
        """
        if not self.signal_subscriber:
            logger.error("ZMQTrader: No signal subscriber in listen loop")
            return
        logger.info("ZMQTrader: Starting signal listen loop")
        try:
            while True:
                try:
                    topic_str, msg_bytes = await self.signal_subscriber.recv_multipart()
                except ValueError as exc:
                    logger.error("Subscriber frame refused: reason={}", exc)
                    continue
                if topic_str == "system.symbol_aliases":
                    logger.info("ZMQTrader: Received symbol_aliases update, refreshing cache")
                    SymbolMapperService.get_instance().trigger_cache_invalidation(fail_fast=False)
                    continue
                if topic_str == "system.settings":
                    await self._handle_settings_update(msg_bytes)
                    continue
                if topic_str.startswith("orders.events."):
                    await self._dispatch_order_event(topic_str, msg_bytes)
                    continue
                if topic_str.startswith("system.heartbeats.executor."):
                    self._handle_executor_heartbeat(topic_str, msg_bytes)
                    continue
                await self._handle_signal_message(topic_str, msg_bytes)
        except asyncio.CancelledError:
            logger.info("ZMQTrader: Signal listen loop cancelled")
            raise
        except Exception as exc:
            logger.error("TraderCoordinator signal listener failed: {}", type(exc).__name__)
            raise

    async def _handle_signal_message(self, topic: str, payload: bytes) -> None:
        """Decode and deliver one signal."""
        try:
            signal = SignalData.from_json(payload.decode())
        except (UnicodeDecodeError, ValidationError) as exc:
            logger.error(
                "Strategy signal frame refused: topic={} reason={}", topic, type(exc).__name__
            )
            return
        self._gap_detector.check(
            topic, signal.session_id, signal.sequence_id, wallet_public_id=signal.wallet_public_id
        )
        logger.info(f"ZMQTrader: Received signal from {topic}: {signal}")
        self._current_topic = topic
        await self._on_signal(signal)

    async def _on_signal(self, signal: SignalData) -> None:
        """Contain operational refusals and read or write failures per signal."""
        try:
            await self._route_signal(signal)
        except (
            ValueError,
            KeyError,
            SQLAlchemyError,
            InstrumentSpecMissingError,
            OSError,
            TimeoutError,
            CapsViolationError,
            ShardOwnershipError,
            RuntimeError,
        ) as exc:
            reason = str(exc) or type(exc).__name__
            self._log_signal_refusal(signal, reason)
            await self._refuse_claimed_oneshot_signal(signal, reason)
            code = exc.cap_type if isinstance(exc, CapsViolationError) else type(exc).__name__
            await self._report_refused_close(signal, code)

    @staticmethod
    def _log_signal_refusal(signal: SignalData, reason: str) -> None:
        """Log a refusal where the final order quantity and cap are unavailable."""
        logger.error(
            "Strategy signal refused: strategy={} instrument={} qty=None cap=None wallet={} reason={}",
            signal.strategy_name,
            signal.instrument,
            signal.wallet_public_id,
            reason,
        )

    async def _refuse_claimed_oneshot_signal(
        self,
        signal: SignalData,
        reason: str,
        shard_key: str | None = None,
    ) -> None:
        """Close an unclaimed one-shot leg when routing, sizing, or execution refuses it."""
        if (
            not signal.strategy_name
            or not signal.public_id
            or not signal.wallet_public_id.strip()
            or signal.exchange == ExchangeEnum.PAPER
            or signal.exchange not in get_args(OrderExchange)
            or not isinstance(self.repository, SQLAlchemyRepository)
        ):
            return
        resolved_shard = shard_key or compute_shard_key(
            instrument=signal.instrument,
            exchange=cast(OrderExchange, signal.exchange),
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=signal.wallet_public_id,
            strategy_tag=None,
        )
        ownership = getattr(self, "_ownership", None)
        if ownership is not None and not ownership.owns(resolved_shard):
            return
        refusal = SignalRefusal(
            strategy_name=signal.strategy_name,
            signal_public_id=signal.public_id,
            wallet_public_id=signal.wallet_public_id,
            exchange=signal.exchange,
            instrument=signal.instrument,
            shard_key=resolved_shard,
            reason=reason,
            ownership=ownership,
        )
        try:
            await refuse_oneshot_signal(self.repository, refusal)
        except SQLAlchemyError, ShardOwnershipError, RuntimeError:
            logger.exception(
                "TraderCoordinator: failed to close refused one-shot signal {}",
                signal.public_id,
            )

    async def _refuse_signal(
        self, signal: SignalData, reason: str, shard_key: str | None = None
    ) -> None:
        """End a refused signal in the one-shot journal and report a refused close."""
        await self._refuse_claimed_oneshot_signal(signal, reason, shard_key)
        await self._report_refused_close(signal, reason)

    def _may_close_live_position(self, signal: SignalData) -> bool:
        """Return whether a live signal asks for less than the known position.

        Without an engine the position is unknown. A flat or short target then
        counts as a close, because silence would hide an open position.
        """
        if signal.exchange == ExchangeEnum.PAPER or not signal.wallet_public_id.strip():
            return False
        target = signal.strength if signal.side == TradeSideEnum.BUY else -signal.strength
        key = self._build_engine_key(
            signal.instrument, signal.exchange, ExecutionModeEnum.LIVE, signal.wallet_public_id
        )
        engine = self.engines.get(key)
        if engine is None:
            return target <= 0
        position = engine.position_qty
        return position != 0 and (target * position <= 0 or abs(target) < abs(position))

    async def _report_refused_close(self, signal: SignalData, reason: str) -> None:
        """Ask the notify service to tell the owners that a live close did not happen.

        A reached target needs no order, and an order in flight reports its own
        end. The send never waits, and a failed report never reaches the signal path.

        Args:
            signal: Refused strategy signal.
            reason: Short refusal code without database details.
        """
        publisher = getattr(self, "msg_publisher", None)
        if publisher is None or reason in _NO_REFUSED_CLOSE:
            return
        try:
            if not self._may_close_live_position(signal):
                return
            page = StrategyCloseRefusedPage(
                sequence_id=self._tracker.next_sequence(STRATEGY_CLOSE_REFUSED_TOPIC),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                session_id=self._tracker.session_id,
                strategy_name=signal.strategy_name or "unknown",
                wallet_public_id=signal.wallet_public_id,
                exchange=signal.exchange,
                instrument=signal.instrument,
                reason=reason,
            )
            await publisher.send(STRATEGY_CLOSE_REFUSED_TOPIC, page, flags=zmq.NOBLOCK)
        except Exception as exc:
            logger.warning("Could not report a refused close: {}", type(exc).__name__)

    async def _report_recovery_refusals(self) -> None:
        """Keep telling the notify service which orders are refused until a restart.

        The notifier starts after this process and a frame can be lost, so the
        notice repeats. The send never waits, and no failure here reaches trading.
        """
        publisher = self.msg_publisher
        while publisher is not None:
            try:
                for refusal in self._recovery_refusals():
                    page = RecoveryRefusalPage(
                        sequence_id=self._tracker.next_sequence(RECOVERY_REFUSAL_TOPIC),
                        public_id=str(uuid7()),
                        timestamp=datetime.now(UTC),
                        session_id=self._tracker.session_id,
                        refusal=refusal,
                    )
                    await publisher.send(RECOVERY_REFUSAL_TOPIC, page, flags=zmq.NOBLOCK)
            except Exception as exc:
                logger.warning("Could not report a recovery refusal: {}", type(exc).__name__)
            await asyncio.sleep(_RECOVERY_REFUSAL_REPEAT_SECONDS)

    def _recovery_refusals(self) -> list[RecoveryRefusal]:
        """Name every refused live market, or no market at all when all orders are refused."""
        if self._recovery_certification_failed:
            return [RecoveryRefusal()]
        failed = [
            RecoveryRefusal(
                market=f"{instrument} on {exchange} (wallet {short or 'unknown'})",
                wallet_public_id=self._wallet_short_to_id.get(short),
            )
            for exchange, instrument, mode, short in sorted(self._failed_recovery_shard_prefixes)
            if mode == ExecutionModeEnum.LIVE
        ]
        unowned = [
            RecoveryRefusal(market=f"{instrument} on {exchange} (all wallets)", unowned_fill=True)
            for exchange, instrument in sorted(self._unowned_fill_scopes)
            if exchange != ExchangeEnum.PAPER
        ]
        return failed + unowned

    def get_health(self) -> HealthStatus:
        """Say whether live orders are refused until a restart.

        The workers start once recovery is over. Before that, another recovery
        attempt can still withdraw a refusal, so nothing is reported yet.

        Returns:
            "error" when every order is refused, "warning" when single markets are.
        """
        refusals = self._recovery_refusals() if self._lifetime.workers else []
        if any(refusal.market is None for refusal in refusals):
            return HealthStatusEnum.ERROR
        return HealthStatusEnum.WARNING if refusals else HealthStatusEnum.HEALTHY

    def order_refusal_reason(
        self,
        *,
        exchange: str,
        instrument: str,
        shard_key: str,
        order: RecoveryOrderTerms | None = None,
    ) -> str | None:
        """Say why this trader refuses a new order on this shard until a restart.

        Checks in-memory state only, and only after startup recovery has
        finished (workers started) and only when this coordinator owns
        ``shard_key``. Before recovery finishes a retry can still certify the
        shard, and a foreign shard belongs to another coordinator instance.

        Args:
            exchange: Effective execution exchange of the order.
            instrument: Native instrument symbol of the order.
            shard_key: Computed shard key of the order.
            order: Optional order terms enabling the wallet-proved Kraken Spot
                cash-sell exception when all constraints match.

        Returns:
            Plain-language refusal cause matching ``last_error``, or None.
        """
        if not self._lifetime.workers:
            return None
        if self._ownership is not None and not self._ownership.owns(shard_key):
            return None
        return self._scope_refusal_reason(
            exchange=exchange,
            instrument=instrument,
            shard_key=shard_key,
            order=order,
        )

    async def _routing_guard_outcome(
        self, signal: SignalData, context: SignalRoutingContext
    ) -> tuple[bool, str | None]:
        """Run pre-execution routing guards in original order and return incident reason."""
        if self._refuse_unowned_fill_execution(context.exchange, signal.instrument):
            return True, "unowned-fill"
        if self._refuse_failed_recovery_shard(context.shard_key):
            return True, "recovery-shard"
        if self._should_drop_signal_for_foreign_shard(context.shard_key):
            return True, None
        if self._should_drop_signal_for_unhealthy_executor(context):
            return True, "executor-unhealthy"
        halt_key = self._resolve_signal_halt_key(context)
        if self.trade_service.is_halted(halt_key):
            logger.warning(f"ZMQTrader: shard {halt_key} is halted, dropping signal")
            return True, "shard-halted"
        if await self._grouped_signal_blocked_by_halt(signal):
            return True, "paired-halt"
        return False, None

    async def _route_signal(self, signal: SignalData) -> None:
        """Validate routing and submit one eligible strategy signal."""
        if self._refuse_uncertified_order_execution(
            f"strategy signal {signal.public_id} for {signal.instrument}"
        ):
            await self._refuse_signal(signal, "recovery-uncertified")
            return
        context = self._build_signal_routing_context(signal)
        if context is None:
            await self._refuse_signal(signal, "routing-invalid")
            return
        blocked, refusal_reason = await self._routing_guard_outcome(signal, context)
        if blocked:
            if refusal_reason is not None:
                await self._refuse_signal(signal, refusal_reason, context.shard_key)
            return
        assert (
            self.execution_publisher is not None
        ), "execution_publisher not initialized - _setup_external_execution must be called first"
        policy = None
        if context.exchange != ExchangeEnum.PAPER:
            policy = await resolve_live_signal_policy(self.repository, signal)
        await self._execute_routed_signal(signal, context, policy)

    @staticmethod
    def _has_fill(events: list[VenueEventRow]) -> bool:
        """Return whether any event of an order reports an executed quantity."""
        return any(
            event["event_type"] == "fill_observed" or (event["cum_fill_size"] or 0.0) > 0.0
            for event in events
        )

    @staticmethod
    def _own_paper_events(
        engine: TradingEngineService, events: list[VenueEventRow]
    ) -> list[VenueEventRow]:
        """Return the paper events of the engine's own instrument and wallet."""
        scope = (ExchangeEnum.PAPER, engine.instrument, engine.wallet_public_id or "")
        return [
            event
            for event in events
            if (event["exchange"], event["instrument"], event["wallet_public_id"]) == scope
        ]

    async def _paper_order_ended_unfilled(
        self, engine: TradingEngineService, client_order_id: str
    ) -> bool:
        """Return whether stored evidence proves that a paper order ended without a fill.

        A stored fill is no such proof: the engine still waits for this order, so it
        has not booked that fill, and its position is too small or too large until
        recovery books it. Otherwise the newest event about the submit decides: an end
        at the venue, or a rejection of an order that was never accepted. Without such
        an event the command must have been rejected, cancelled, expired or failed,
        and must not carry an order ID of the venue.

        Only the paper venue, the engine's instrument and its own wallet can prove the
        end of its order. A fill counts against the proof wherever it was stored.

        Args:
            engine: The paper engine that waits for the order.
            client_order_id: The pending order's client id.

        Returns:
            True when a new order cannot add to anything that this one bought or sold.
        """
        repository = cast(SQLAlchemyRepository, self.repository)
        wallet_public_id = engine.wallet_public_id or ""
        events = await repository.get_order_lifecycle_events([client_order_id])
        if self._has_fill(events):
            return False
        submit = [
            event["event_type"]
            for event in self._own_paper_events(engine, events)
            if event["event_type"] in _SUBMIT_EVENTS
        ]
        if submit:
            return submit[-1] == "order_terminal" or (
                submit[-1] == "order_rejected" and "order_accepted" not in submit
            )
        command = await repository.get_active_create_command_by_client_order_id(
            client_order_id, ExchangeEnum.PAPER
        )
        return (
            command is not None
            and (command["wallet_public_id"] or "") == wallet_public_id
            and command["exchange_order_id"] is None
            and command["status"] in _UNFILLED_END_STATUSES
        )

    async def _recall_open_paper_order(self, engine: TradingEngineService) -> None:
        """Give an idle paper engine back an accepted order that recovery missed.

        Recovery after a restart finds open orders by their rows, and the paper venue
        stores such a row on a best-effort basis. The command and the acceptance event
        are stored apart from it. An unfinished command of this engine that was
        accepted, but has neither a fill nor an end, is still open at the venue.
        Recovery books stored fills, so a filled order needs no recall.

        Args:
            engine: A paper engine that waits for no order.

        Raises:
            RuntimeError: When another shard already owns the order's fill route. The
                engine stays untouched, and the caller refuses the signal.
        """
        repository = cast(SQLAlchemyRepository, self.repository)
        commands = await repository.get_active_commands_for_exchange(
            ExchangeEnum.PAPER, datetime.now(UTC)
        )
        for command in commands:
            if (
                command["command_type"] not in _ORDER_COMMAND_TYPES
                or command["shard_key"] != engine._shard_key
                or (command["wallet_public_id"] or "") != (engine.wallet_public_id or "")
            ):
                continue
            client_order_id = command["client_order_id"]
            events = self._own_paper_events(
                engine, await repository.get_order_lifecycle_events([client_order_id])
            )
            accepted = any(event["event_type"] == "order_accepted" for event in events)
            if not accepted or self._has_fill(events):
                continue
            if await self._paper_order_ended_unfilled(engine, client_order_id):
                continue
            if not self._mark_order_in_flight(engine, client_order_id):
                raise RuntimeError(f"open paper order {client_order_id} is routed to another shard")
            engine.rearm_pending_intent(client_order_id)
            return

    @staticmethod
    def _refresh_pending_guard(engine: TradingEngineService, client_order_id: str) -> bool:
        """Give an order a fresh timeout window if the engine still waits for it.

        Args:
            engine: The engine whose guard is refreshed.
            client_order_id: The order that the engine waited for before a read.

        Returns:
            False when a fill or a cancellation has released the engine meanwhile.
        """
        if engine.pending_client_order_id != client_order_id:
            return False
        return engine.rearm_pending_intent(client_order_id)

    async def _hold_guard_of_unsettled_paper_order(self, engine: TradingEngineService) -> None:
        """Keep the in-flight guard of a paper order until it is known to be settled.

        The engine clears a guard after ``IN_FLIGHT_TIMEOUT`` without asking what
        became of the order, so the next target would repeat an order that is still
        open, or one whose fill never reached the engine. Unless the order is proven
        to have ended without a fill, it gets a fresh timeout window instead, and the
        engine refuses the signal. The guard then ends with the order's own fill or
        cancellation, or with a restart, whose recovery books stored fills. A failed
        read raises, and the caller refuses the signal with the guard in place.

        The read does not wait for the timeout, because the timeout could
        otherwise elapse between this check and the engine's own. The pending
        order is compared again after the read, because a fill or a cancellation
        that arrives meanwhile has already released the engine.

        Args:
            engine: The paper engine that is about to size a signal.
        """
        if not engine.order_in_flight:
            await self._recall_open_paper_order(engine)
        client_order_id = engine.pending_client_order_id
        if client_order_id is None:
            return
        if await self._paper_order_ended_unfilled(engine, client_order_id):
            return
        if self._refresh_pending_guard(engine, client_order_id):
            logger.warning(
                f"ZMQTrader: paper order {client_order_id} for {engine.instrument} is not "
                f"settled, refusing new orders until its fill or cancellation arrives"
            )

    async def _execute_routed_signal(
        self,
        signal: SignalData,
        context: SignalRoutingContext,
        policy: LiveStrategyOrderPolicy | None,
    ) -> None:
        """Run live admission before creating any paired-execution group."""
        engine = await self._get_or_create_signal_engine(signal, context)
        price = cast(float, signal.price)
        raw_strength: float | Decimal = (
            signal.strength if context.exchange == ExchangeEnum.PAPER else signal.strength_decimal
        )
        desired_units = raw_strength if signal.side == TradeSideEnum.BUY else -raw_strength
        options: StrategySignalOrderOptions = {
            "ai_review_public_id": signal.ai_review_public_id,
            "ai_review_dispatch_version": signal.ai_review_dispatch_version,
            "signal_public_id": signal.public_id,
            "origin": signal.origin,
            "replay_window_start": signal.replay_window_start,
            "replay_window_end": signal.replay_window_end,
        }
        if policy is not None and policy.registry_name == "oneshot_roundtrip":
            options["signal_side"] = signal.side
            options["signal_strength"] = signal.strength
        if context.exchange != ExchangeEnum.PAPER:
            engine._check_in_flight_timeout()
            prepared = await prepare_configured_strategy_order(
                engine, desired_units, price, policy, signal.max_close_base_qty
            )
            if prepared is None:
                reason = getattr(engine, "last_sizing_refusal_reason", None) or "sizing"
                await self._refuse_signal(signal, reason, context.shard_key)
                return
            options["policy"] = policy
            options["prepared"] = prepared
        else:
            await self._hold_guard_of_unsettled_paper_order(engine)
        self.last_signal_time[context.engine_key] = time.time()
        strategy_name = signal.strategy_name or "unknown"
        logger.info(
            f"ZMQTrader: Processing signal from {strategy_name} - "
            f"{context.engine_key} {signal.side} "
            f"(strength={signal.strength:.2f}, price={price:.2f}, "
            f"desired_units={desired_units:.4f})"
        )
        signaled_at = signal.fired_at.timestamp()
        prev_oid = engine.pending_client_order_id
        group_public_id = await self._ensure_paired_execution_group(signal)
        options["grouped_correlation_id"] = group_public_id
        command_public_id = await engine.execute_desired_units(
            desired_units, price, signaled_at=signaled_at, **options
        )
        if command_public_id is None:
            await self._report_refused_close(
                signal, getattr(engine, "last_sizing_refusal_reason", None) or CLOSE_NOT_SENT
            )
        new_oid = engine.pending_client_order_id
        if new_oid and new_oid != prev_oid:
            self._register_order_shard_key(
                new_oid, engine._shard_key, getattr(engine, "wallet_public_id", "") or ""
            )
            if group_public_id is not None and command_public_id is not None:
                await self._register_and_arm_paired_leg(
                    signal,
                    engine,
                    group_public_id=group_public_id,
                    command_public_id=command_public_id,
                    client_order_id=new_oid,
                )

    def _refuse_uncertified_order_execution(self, attempt: str) -> bool:
        """Refuse an order attempt while recovered state is uncertified.

        Recovery certification is currently process-global, so one
        contradiction refuses every strategy, wallet, instrument, mode,
        manual surface, plan, and command type handled by this coordinator.

        Args:
            attempt: Human-readable description of the refused attempt.

        Returns:
            True when recovery certification failed and the caller must
            return or raise before creating or publishing an order.
        """
        if not getattr(self, "_recovery_certification_failed", False):
            return False
        logger.error(
            "TraderCoordinator: refusing {} because recovery certification failed; "
            "global order execution remains halted",
            attempt,
        )
        return True

    def _refuse_unowned_fill_execution(self, exchange: str, instrument: str) -> bool:
        """Keep an instrument with an unapplied fill closed until restart recovery."""
        if (exchange, instrument) not in getattr(self, "_unowned_fill_scopes", set()):
            return False
        logger.error(
            "TraderCoordinator: refusing order execution for {}/{}: "
            "an instrument fill has no owning engine",
            exchange,
            instrument,
        )
        return True

    def _refuse_failed_recovery_shard(self, shard_key: str) -> bool:
        """Keep a failed recovery scope closed even when other scopes certify."""
        parsed = parse_shard_key(shard_key)
        if parsed is None or parsed[:4] not in getattr(
            self, "_failed_recovery_shard_prefixes", set()
        ):
            return False
        logger.error(
            "TraderCoordinator: refusing order execution for {}: shard recovery uncertified",
            shard_key,
        )
        return True

    async def _grouped_signal_blocked_by_halt(self, signal: SignalData) -> bool:
        """Fast-reject a NEW grouped signal whose pair scope is durably halted.

        Only grouped signals (``paired_group_id`` set) on a SQL repository are
        checked: a durable ``paired_execution_halts`` row on the
        ``(wallet, strategy, group_key)`` scope means a prior group on this pair
        broke with exposure (compensation pending), so opening a new group would
        stack a second one-sided position. Identity is normalized exactly as
        :meth:`_ensure_paired_execution_group` stores it (wallet ``or ""``,
        strategy ``or "unknown"``) so the query matches the projected halt.
        Fails CLOSED: any DB error drops the grouped signal rather than risk a
        naked group. Non-grouped signals keep the cheap in-memory shard-halt gate
        and never reach the DB here; the no-SQL-repository test path is unguarded
        because the guard tables do not exist there.
        """
        group_id = signal.paired_group_id
        if group_id is None:
            return False
        group_key = signal.paired_group_key
        if group_key is None:
            return False
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        wallet_public_id = signal.wallet_public_id or ""
        strategy_id = signal.strategy_name or "unknown"
        try:
            halt = await self.repository.get_active_paired_execution_halt(
                wallet_public_id, strategy_id, group_key
            )
        except Exception as exc:
            logger.warning(
                f"ZMQTrader: paired-execution halt check failed for group {group_id}, "
                f"dropping grouped signal (fail-closed): {exc}"
            )
            return True
        if halt is None:
            return False
        logger.warning(
            f"ZMQTrader: pair scope halted ({strategy_id}/{group_key}), "
            f"dropping grouped signal {group_id}"
        )
        return True

    async def _ensure_paired_execution_group(self, signal: SignalData) -> str | None:
        """Ensure a paired-execution group row exists for a grouped signal.

        Returns the group ``public_id`` (== ``signal.paired_group_id``) so the
        engine stamps it as the command ``correlation_id`` — held by the outbox
        arming gate until the group arms — or ``None`` for a standalone signal
        or a non-SQL repository (tests). ``ensure_paired_execution_group`` is
        idempotent, so sibling coordinators that each own a leg of the same
        group race safely on the active-unique ``public_id``: the first creates
        the assembling group, the rest no-op. The group must be committed
        BEFORE the leg's command is inserted so the gate classifies the command
        as grouped (held) rather than non-grouped (dispatchable).
        """
        group_id = signal.paired_group_id
        if group_id is None:
            return None
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        size = signal.paired_group_size
        policy = signal.paired_group_policy
        group_key = signal.paired_group_key
        if size is None or policy is None or group_key is None:
            return None
        now = datetime.now(UTC)
        row: PairedExecutionGroupInsertRow = {
            "public_id": group_id,
            "wallet_public_id": signal.wallet_public_id or "",
            "operator_public_id": signal.operator_public_id or None,
            "strategy_id": signal.strategy_name or "unknown",
            "policy": policy,
            "expected_leg_count": size,
            "group_key": group_key,
            "status": PairedExecutionGroupStatusEnum.ASSEMBLING.value,
            "assembly_deadline": now
            + timedelta(seconds=_bootstrap_settings.paired_execution_assembly_timeout_s),
            "fill_deadline": now
            + timedelta(seconds=_bootstrap_settings.paired_execution_fill_timeout_s),
            "created_at": now,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence(f"paired.group.{group_id}"),
            "timestamp": now,
        }
        await self.repository.ensure_paired_execution_group(row)
        return group_id

    async def _register_and_arm_paired_leg(
        self,
        signal: SignalData,
        engine: TradingEngineService,
        *,
        group_public_id: str,
        command_public_id: str,
        client_order_id: str,
    ) -> None:
        """Register this coordinator's leg, then arm the group when complete.

        Inserts the ``paired_execution_leg`` bound to the just-inserted command
        (so the outbox gate can match the leg to its command), then attempts the
        validated ``assembling -> armed`` CAS. On a successful arm the outbox is
        notified so the now-armed group's held commands dispatch together.
        Cross-coordinator, the last leg to register sees the full set and wins
        the arm; the others' CAS no-ops. If a sibling never registers, the group
        never arms and no command dispatches — safe (the guard scanner breaks
        the stalled group).
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        leg_index = signal.paired_group_index
        if leg_index is None:
            return
        now = datetime.now(UTC)
        leg_row: PairedExecutionLegInsertRow = {
            "public_id": str(uuid7()),
            "group_public_id": group_public_id,
            "leg_index": leg_index,
            "exchange": engine.exchange,
            "mode": engine.mode,
            "instrument": signal.instrument,
            "shard_key": engine._shard_key,
            "side": signal.side,
            "target_qty": abs(signal.strength),
            "signal_public_id": signal.public_id,
            "command_public_id": command_public_id,
            "client_order_id": client_order_id,
            "status": PairedExecutionLegStatusEnum.PENDING.value,
            "wallet_public_id": signal.wallet_public_id or "",
            "operator_public_id": signal.operator_public_id or None,
            "created_at": now,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence(f"paired.leg.{group_public_id}"),
            "timestamp": now,
        }
        await self.repository.insert_paired_execution_leg(leg_row)
        armed = await self.repository.try_arm_paired_execution_group_if_complete(
            group_public_id,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence(f"paired.arm.{group_public_id}"),
        )
        if armed and self.outbox is not None:
            self.outbox.notify()
            logger.info(f"Paired-execution group armed, outbox notified: {group_public_id}")

    def _build_signal_routing_context(self, signal: SignalData) -> SignalRoutingContext | None:
        """Parse and validate the routing identity for one signal."""
        parsed = parse_signal_topic(self._current_topic)
        if parsed is None:
            logger.warning(f"ZMQTrader: Invalid signal topic format: {self._current_topic}")
            return None
        exchange = self._validate_signal_exchange(parsed.exchange)
        if exchange is None:
            return None
        if not self._validate_live_signal_route(parsed, signal):
            return None
        if not self._validate_signal_payload(signal, exchange):
            return None
        wallet_public_id = signal.wallet_public_id or ""
        strategy_tag = parsed.signal_type if exchange == ExchangeEnum.PAPER else None
        execution_mode = (
            ExecutionModeEnum.PAPER if exchange == ExchangeEnum.PAPER else ExecutionModeEnum.LIVE
        )
        if (
            exchange == ExchangeEnum.PAPER
            and self._ownership is not None
            and self._ownership.instance_count > 1
        ):
            logger.error(
                "ZMQTrader: refusing paper signal for {} under N>1 partitioning "
                "(instance {}/{}). Paper shard keys embed the strategy tag, which the "
                "Order table cannot persist, so an in-flight paper order cannot be "
                "recovered after a crash and its fills would be silently lost. Run paper "
                "strategies on a single coordinator instance until durable paper shard "
                "identity lands.",
                signal.instrument,
                self._ownership.instance_id,
                self._ownership.instance_count,
            )
            return None
        if not wallet_public_id.strip():
            logger.warning("ZMQTrader: dropping signal with missing or blank wallet_public_id")
            return None
        return SignalRoutingContext(
            exchange=exchange,
            mode=parsed.signal_type,
            strategy_tag=strategy_tag,
            wallet_public_id=wallet_public_id,
            operator_public_id=signal.operator_public_id or "",
            engine_key=self._build_engine_key(
                signal.instrument,
                exchange,
                parsed.signal_type,
                wallet_public_id,
            ),
            shard_key=compute_shard_key(
                instrument=signal.instrument,
                exchange=exchange,
                mode=execution_mode,
                wallet_public_id=wallet_public_id,
                strategy_tag=strategy_tag,
            ),
        )

    def _validate_live_signal_route(self, parsed: ParsedSignalTopic, signal: SignalData) -> bool:
        """Reject mismatched live routing before selecting or creating an engine."""
        if parsed.exchange == signal.exchange == ExchangeEnum.PAPER:
            return True
        if (
            parsed.exchange == signal.exchange
            and parsed.instrument == signal.instrument
            and parsed.signal_type == ExecutionModeEnum.LIVE
            and signal.origin == "live"
        ):
            return True
        self._log_signal_refusal(signal, "live topic and envelope do not match")
        return False

    def _validate_signal_exchange(self, exchange_str: str) -> OrderExchange | None:
        """Validate the exchange segment from the current signal topic."""
        if exchange_str in get_args(OrderExchange):
            return cast(OrderExchange, exchange_str)
        logger.warning(f"ZMQTrader: Unknown exchange '{exchange_str}' in topic")
        return None

    def _validate_signal_payload(self, signal: SignalData, exchange: OrderExchange) -> bool:
        """Validate tradeability and price before routing a signal."""
        instrument = signal.instrument
        if not is_tradeable(instrument, exchange):
            logger.warning(
                f"ZMQTrader: instrument {instrument} not tradeable on {exchange}, dropping signal"
            )
            return False
        if not is_positive_finite(signal.price):
            logger.warning(f"ZMQTrader: Invalid signal (missing or invalid price): {signal}")
            return False
        return True

    def _should_drop_signal_for_foreign_shard(self, shard_key: str) -> bool:
        """Return whether the current coordinator does not own the routed shard."""
        if self._ownership is None or self._ownership.owns(shard_key):
            return False
        logger.debug(
            "ZMQTrader: dropping signal for foreign shard {} (owner {}/{})",
            shard_key,
            self._ownership.instance_id,
            self._ownership.instance_count,
        )
        return True

    def _executor_health_scope(self, exchange: OrderExchange, wallet_short: str) -> str:
        """Return the stable executor venue-health scope key."""
        if wallet_short:
            return f"{exchange}:{wallet_short}"
        return f"{exchange}:legacy"

    def _signal_executor_health_scope(self, context: SignalRoutingContext) -> str:
        """Return the executor venue-health scope for a routed signal."""
        wallet_short = (
            compute_wallet_short(context.wallet_public_id) if context.wallet_public_id else ""
        )
        return self._executor_health_scope(context.exchange, wallet_short)

    def _should_drop_signal_for_unhealthy_executor(self, context: SignalRoutingContext) -> bool:
        """Return whether executor health has fail-closed this exchange wallet."""
        scope = self._signal_executor_health_scope(context)
        if scope not in self._unhealthy_executor_scopes:
            return False
        self.trade_service.halt_shard(context.shard_key, self._venue_health_reason(scope))
        logger.warning(
            f"ZMQTrader: executor venue health halted {scope}, dropping signal "
            f"for shard {context.shard_key}"
        )
        return True

    def _handle_executor_heartbeat(self, topic: str, payload: bytes) -> None:
        """Apply executor venue-health heartbeat metadata to real shard halts."""
        parts = topic.split(".")
        if len(parts) not in (4, 5):
            logger.warning(f"ZMQTrader: invalid executor heartbeat topic {topic}")
            return
        exchange = self._validate_signal_exchange(parts[3])
        if exchange is None:
            return
        wallet_short = parts[4] if len(parts) == 5 else ""
        try:
            heartbeat = HeartbeatData.from_json(payload.decode())
        except Exception as exc:
            logger.warning(f"ZMQTrader: invalid executor heartbeat payload on {topic}: {exc}")
            return
        scope = self._executor_health_scope(exchange, wallet_short)
        if heartbeat.meta.get("venue_health_halt_recommended") is True:
            self._venue_recovery_claims.pop(scope, None)
            self._unhealthy_executor_scopes.add(scope)
            self._halt_known_executor_scope_shards(
                exchange, wallet_short, self._venue_health_reason(scope)
            )
            return
        if heartbeat.meta.get("venue_health_recovered") is not True:
            return
        if not self._is_current_report(heartbeat.timestamp):
            return
        if self._is_recovery_sustained(scope, heartbeat.session_id):
            self._unhealthy_executor_scopes.discard(scope)
            self._release_venue_health_halts(self._venue_health_reason(scope))

    def _is_current_report(self, sent: datetime) -> bool:
        """Report whether a recovery report describes the present.

        Args:
            sent: Timestamp of the report.

        Returns:
            False for an old or timezone-less report, and for one read while
            other messages are queued, since a drained backlog is not live.
        """
        if self.signal_subscriber is not None and self.signal_subscriber.has_pending():
            return False
        if sent.tzinfo is None:
            return False
        return abs(datetime.now(UTC) - sent) <= _VENUE_RECOVERY_MAX_AGE

    def _is_recovery_sustained(self, scope: str, session_id: str) -> bool:
        """Report whether one session has claimed recovery for long enough.

        A halt applies at once, whichever session or order it arrives in, and
        restarts the wait, as do a claim from another session and a silence
        longer than ``_VENUE_RECOVERY_MAX_GAP_SECONDS``.

        Args:
            scope: Executor venue-health scope.
            session_id: Session of the heartbeat that reports recovery.

        Returns:
            True once the claims span ``_VENUE_RECOVERY_HOLD_SECONDS``.
        """
        now = time.monotonic()
        session, since, latest = self._venue_recovery_claims.get(scope, ("", now, now))
        if session != session_id or now - latest > _VENUE_RECOVERY_MAX_GAP_SECONDS:
            since = now
        self._venue_recovery_claims[scope] = (session_id, since, now)
        return now - since >= _VENUE_RECOVERY_HOLD_SECONDS

    @staticmethod
    def _venue_health_reason(scope: str) -> str:
        """Return the shard halt reason owned by one executor scope."""
        return f"venue-health:{scope}"

    def _release_venue_health_halts(self, reason: str) -> None:
        """Release one scope's venue-health halt and nothing else.

        A shard that is also halted for another reason stays halted.

        Args:
            reason: Exact halt reason of the recovered scope.
        """
        for shard_key, held in self.trade_service.shard_halt_reasons_with_prefix(reason):
            if held == reason:
                self.trade_service.unhalt_shard(shard_key, reason)

    def _halt_known_executor_scope_shards(
        self,
        exchange: OrderExchange,
        wallet_short: str,
        reason: str,
    ) -> None:
        """Halt known real shards matching an executor exchange wallet scope."""
        for shard_key in sorted(self.trade_service.known_shard_keys()):
            parsed = parse_shard_key(shard_key)
            if parsed is None:
                continue
            shard_exchange, _instrument, _mode, shard_wallet_short, _strategy_tag = parsed
            if shard_exchange == exchange and shard_wallet_short == wallet_short:
                self.trade_service.halt_shard(shard_key, reason)

    def _resolve_signal_halt_key(self, context: SignalRoutingContext) -> str:
        """Resolve the shard key used by the halt guard."""
        if context.engine_key in self.engines:
            return self.engines[context.engine_key]._shard_key
        return context.shard_key

    async def _get_or_create_signal_engine(
        self,
        signal: SignalData,
        context: SignalRoutingContext,
    ) -> TradingEngineService:
        """Fetch the routed engine or create it with the current settings."""
        existing = self.engines.get(context.engine_key)
        if existing is not None:
            if context.exchange != ExchangeEnum.PAPER:
                if existing.wallet_public_id != context.wallet_public_id:
                    raise ValueError("live signal wallet conflicts with the registered engine")
                existing.instrument_specs = await self._resolve_instrument_specs(
                    signal.instrument, context.exchange
                )
            return existing
        logger.info(f"ZMQTrader: Creating new engine for {context.engine_key}")
        if context.exchange == ExchangeEnum.PAPER:
            await self._ensure_instrument(signal.instrument, exchange=context.exchange)
        risk = RiskEvaluator(
            RiskConfigModel(
                r_per_trade=self.settings.risk_r_per_trade,
                max_leverage=self.settings.risk_max_leverage,
                max_drawdown=self.settings.risk_max_drawdown,
            )
        )
        specs_map = await self._resolve_instrument_specs(signal.instrument, context.exchange)
        assert self.msg_publisher is not None, "MessagePublisher not initialized"
        repo_for_engine = (
            self.repository if isinstance(self.repository, SQLAlchemyRepository) else None
        )
        engine = TradingEngineService(
            signal.instrument,
            execution_socket=self.msg_publisher,
            risk=risk,
            cfg=EngineConfigModel(),
            instrument_specs=specs_map,
            exchange=context.exchange,
            repository=repo_for_engine,
            outbox=self.outbox,
            strategy_tag=context.strategy_tag,
            wallet_public_id=context.wallet_public_id,
            operator_public_id=context.operator_public_id,
            ownership=self._ownership,
            caps_enforcer=self._caps_enforcer,
        )
        incumbent = self.engines.get(context.engine_key)
        if incumbent is not None:
            if (
                incumbent._shard_key != engine._shard_key
                or incumbent.wallet_public_id != engine.wallet_public_id
            ):
                self._recovery_certification_failed = True
                raise RuntimeError("signal owner conflicts with the registered engine")
            return incumbent
        self.engines[context.engine_key] = engine
        self.last_signal_time[context.engine_key] = 0.0
        return engine

    async def _signal_health_monitor(self) -> None:
        """Monitor signal health and warn on signal gaps.

        Periodically checks when last signal was received for each engine
        and logs warnings if no signals received within timeout.
        """
        signal_timeout = 60.0
        while True:
            await asyncio.sleep(5.0)
            current_time = time.time()
            for engine_key in self.engines:
                last_signal = self.last_signal_time.get(engine_key, 0)
                if current_time - last_signal > signal_timeout:
                    logger.debug(f"ZMQTrader: No signals for {engine_key} in {signal_timeout}s")


async def run_zmq_trader(
    signal_topics: list[str] | None = None,
) -> None:
    """Run the ZMQ trader coordinator.

    Convenience function to create and run a TraderCoordinator.

    Args:
        signal_topics: List of ZMQ topic prefixes to subscribe to.
    """
    trader = TraderCoordinator(signal_topics=signal_topics)
    try:
        await trader.start()
    except KeyboardInterrupt:
        logger.info("TraderCoordinator stopped by user")
    finally:
        await trader.stop()
