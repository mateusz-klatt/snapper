"""Base class for order execution services.

Provides common functionality for ZeroMQ-based execution services
that handle order placement and fill reporting.
"""

import asyncio
import base64
import contextlib
import json
import math
import random
import re
import sys
import time
from abc import ABC
from abc import abstractmethod
from collections import Counter
from collections import OrderedDict
from collections.abc import AsyncGenerator
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import InvalidOperation
from functools import cached_property
from functools import partial
from typing import Any
from typing import ClassVar
from typing import Literal
from typing import cast
from uuid import uuid7

import httpx
import zmq
import zmq.asyncio
from loguru import logger

from snapper.application.engine.service import compute_shard_key
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.live_wallet_paging import LiveWalletSafetyPage
from snapper.application.notify.unmatched_fill_paging import UNMATCHED_FILL_TOPIC
from snapper.application.notify.unmatched_fill_paging import UnmatchedFillPage
from snapper.application.oneshot_roundtrip.evidence import refuse_unconfirmed_buy_price
from snapper.application.oneshot_roundtrip.evidence import require_unrotated_submit
from snapper.application.oneshot_roundtrip.records import OneshotCredentialRotationError
from snapper.application.oneshot_roundtrip.venue import is_oneshot_client
from snapper.application.portfolio.account_status import ACCOUNT_FRESHNESS_CEILING_S
from snapper.application.portfolio.account_view import build_portfolio_account_state
from snapper.application.portfolio.execution_chain import execution_chain_genesis
from snapper.application.portfolio.fill_booking import CORRECTIVE_EXEC_ID_PREFIX
from snapper.application.portfolio.fill_booking import EXECUTED_BY_KEY
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import recorded_fee_entries
from snapper.application.portfolio.kraken_margin_ledger import LedgerBoundaryMark
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerObservationRequest
from snapper.application.portfolio.kraken_margin_ledger import run_kraken_margin_ledger_observation
from snapper.application.portfolio.margin_cash_cycle import MarginCashWatch
from snapper.application.portfolio.margin_cash_cycle import margin_cash_key_current
from snapper.application.portfolio.margin_cash_poll import MarginCashPublication
from snapper.application.portfolio.margin_cash_poll import run_margin_cash_poll
from snapper.application.portfolio.reconciliation_dispatch import SpotReplayBoundaryCapture
from snapper.application.portfolio.reconciliation_dispatch import dispatch_portfolio_reconciliation
from snapper.application.portfolio.spot_account_reread import SpotAccountReread
from snapper.application.portfolio.spot_anchor_assembly import build_owned_witnesses_from_reads
from snapper.application.portfolio.spot_anchor_assembly import owned_page_order_ids
from snapper.application.portfolio.spot_anchor_assembly import parse_observed_balances
from snapper.application.portfolio.spot_anchor_assembly import venue_history_tip_from_raw
from snapper.application.portfolio.spot_anchor_bootstrap import SpotAnchorNotCertifiableError
from snapper.application.portfolio.spot_anchor_bootstrap import SpotAnchorObservation
from snapper.application.portfolio.spot_anchor_bootstrap import build_spot_anchor
from snapper.application.portfolio.spot_anchor_ownership import authoritative_execution_order_ids
from snapper.application.portfolio.spot_anchor_ownership import is_venue_order_id
from snapper.application.portfolio.spot_anchor_witness import WitnessOutcome
from snapper.application.portfolio.spot_precision_certification import (
    is_spot_precision_plane_certified,
)
from snapper.application.portfolio.spot_precision_evidence import (
    derive_walutomat_precision_from_raw_balances,
)
from snapper.application.portfolio.walutomat_history_certificate import HistoryRangeEvidence
from snapper.application.portfolio.walutomat_history_certificate import SpotHistoryRangeCapture
from snapper.application.portfolio.walutomat_order_ownership_artifact import (
    recorded_walutomat_order_ownership_guarantee_version,
)
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.services.settings import SettingsService
from snapper.application.trade.command_material import require_consistent_execution_command
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.command_request import parse_shard_key
from snapper.application.trade.execution_observation_ingestion import (
    DurableExecutionObservationSink,
)
from snapper.application.trade.execution_products import product_execution_refusal
from snapper.application.trade.futures_inventory_consumer import FuturesInventoryPresentationError
from snapper.application.trade.futures_inventory_consumer import FuturesInventoryRecoveryObservation
from snapper.application.trade.futures_inventory_consumer import observe_futures_recovery_order
from snapper.application.trade.futures_inventory_consumer import (
    serialize_futures_inventory_positions,
)
from snapper.application.trade.futures_inventory_read import CurrentFuturesInventoryRead
from snapper.application.trade.futures_inventory_read import refresh_current_futures_inventory
from snapper.application.trade.futures_open_inventory import FuturesOpenOrdersSnapshot
from snapper.application.trade.futures_open_inventory import FuturesOpenPositionsSnapshot
from snapper.application.trade.live_cap_exemption import PendingCapExemption
from snapper.application.trade.live_cap_exemption import commit_pending_exemption
from snapper.application.trade.live_cap_exemption import require_live_notional_or_reduction
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_halt_venue import LiveHaltVenueGuard
from snapper.application.trade.live_halt_venue import fail_cancel_command
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import require_live_submit_caps
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.application.trade.native_execution_source_installation import (
    prepare_native_execution_observation_capture,
)
from snapper.application.trade.terminal_evidence import highest_terminal
from snapper.application.trade.terminal_evidence import scoped_order_events
from snapper.application.trade.trade_service import TradeService
from snapper.application.trade.unit_snapshot_route import CapturedExecutionRoute
from snapper.application.trade.unit_snapshot_route import capture_observed_execution_route
from snapper.config.credentials import CredentialResolver
from snapper.config.credentials import CredentialVersion
from snapper.config.settings import AppSettings
from snapper.config.settings import get_settings
from snapper.config.settings import get_settings_service
from snapper.config.settings import get_settings_with_service
from snapper.core.candle_price import STALENESS_THRESHOLD_SECONDS
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_START_UNFINISHED
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.execution_route_authority import ExecutionRouteSelection
from snapper.core.execution_route_authority import client_selection_from_authority
from snapper.core.futures_inventory_read import FuturesInventoryReadSource
from snapper.core.futures_inventory_read import InventoryReadPurpose
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_RETRYABLE_CODES
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import LIVE_SUBMIT_REFUSAL_CODES
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.numeric import covers_fill_quantity
from snapper.core.numeric import is_positive_finite
from snapper.core.types import ORDER_STATUS_REASON_ADOPTED
from snapper.core.types import ORDER_STATUS_REASON_ROW_CONFLICT
from snapper.core.types import ORDER_STATUS_REASON_VENUE_LOOKUP
from snapper.core.types import TERMINAL_FILL_TIMEOUT_SECONDS
from snapper.core.types import TERMINAL_REVIEW_SECONDS
from snapper.core.types import CancelEventType
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionMode
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatus
from snapper.core.types import FillStatusEnum
from snapper.core.types import HealthStatus
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderCommandEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderEventType
from snapper.core.types import OrderExchange
from snapper.core.types import ReplaceEventType
from snapper.core.types import StreamTerminalEventType
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.core.wallet_short import compute_wallet_short
from snapper.data.database_outage import database_outage_boundary
from snapper.data.margin_capture_binding import spot_reservation_clear_after_fill
from snapper.data.missing_order_rows import CheckpointFillWatermark
from snapper.data.missing_order_rows import MissingOrderCommand
from snapper.data.missing_order_rows import get_checkpoint_fill_watermark
from snapper.data.missing_order_rows import get_commands_missing_order_row
from snapper.data.missing_order_rows import is_fill_booked_by_checkpoint
from snapper.data.order_locks import canonical_wallet
from snapper.data.order_resolution_dispatch import DispatchAlreadyDeliveredError
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.order_resolution_dispatch import DispatchRejectedError
from snapper.data.order_resolution_dispatch import require_dispatch_guard
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import guard_row_for_order
from snapper.data.protective_plan_recovery import PROTECTIVE_DISPATCH_EXPIRED
from snapper.data.protective_plan_recovery import PROTECTIVE_PLAN_TYPES
from snapper.data.protective_plan_recovery import retire_expired_protective_child
from snapper.data.repository import OrderIdentityScope
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository import write_loaded_credential_witness
from snapper.data.repository_types import ORDER_FILL_REPORTED
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.repository_types import RecordVenueEventParams
from snapper.data.repository_types import SpotAssetPrecisionEvidenceUpsertRow
from snapper.data.repository_types import SpotExecutionWitnessRow
from snapper.data.repository_types import SpotOwnedOrderPopulation
from snapper.data.repository_types import SpotReconciliationAnchorRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueAccountAttemptRow
from snapper.data.repository_types import VenueAccountStateRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.data.repository_types import VenueEventRow
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import CORE_TO_EXCHANGE_ORDER_TYPE
from snapper.infrastructure.exchanges.contracts import EXCHANGE_TO_CORE_ORDER_TYPE
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecType
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import OpenPositionSnapshot
from snapper.infrastructure.exchanges.contracts import OrderFillSummary
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from snapper.infrastructure.exchanges.contracts import VenueOrderFill
from snapper.infrastructure.exchanges.contracts import VenueOrderFillLegs
from snapper.infrastructure.exchanges.contracts import is_lifecycle_only
from snapper.infrastructure.exchanges.contracts import (
    is_usable_venue_order_id as _is_usable_venue_order_id,
)
from snapper.infrastructure.exchanges.contracts import order_status_is_terminal
from snapper.infrastructure.exchanges.contracts import to_fill_status
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotFoundError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.errors import PaperStopOrderUnsupportedError
from snapper.infrastructure.exchanges.execution_wire_receipts import (
    decode_private_execution_receipt,
)
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import background_ledger_reads
from snapper.infrastructure.exchanges.implementations.kraken import background_private_reads
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.kraken_futures import KrakenFuturesOrderFill
from snapper.infrastructure.exchanges.implementations.kraken_futures import KrakenFuturesOrderFills
from snapper.infrastructure.exchanges.implementations.kraken_futures import total_fill_size
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.infrastructure.network.egress_pool import initialize_executor_egress
from snapper.infrastructure.symbols.functions import is_tradeable
from snapper.infrastructure.symbols.functions import kraken_futures_ws_to_native
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.messaging.executors.patient_start import PatientStart
from snapper.messaging.executors.waiting_commands import WaitingCommand
from snapper.messaging.executors.waiting_commands import WaitingCommands
from snapper.messaging.infrastructure.gap_detector import GapDetector
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import HWM_ORDER_FLOW
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.schemas.data import AccountStateChangedEventData
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import OrderReplaceData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import PortfolioDriftEpisodeEventData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.schemas.data import SymbolAliasUpdateData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message
from snapper.messaging.topics.builders import heartbeat_topic
from snapper.messaging.topics.builders import order_commands_prefix
from snapper.messaging.topics.builders import order_event_topic
from snapper.messaging.topics.builders import parse_order_command_topic
from snapper.utils.logging import set_log_context

_EXCHANGE_NOT_INIT_MSG = "Exchange client not initialized"

_PORTFOLIO_DRIFT_EPISODE_TOPIC = "bus.portfolio_drift_episode"
"""Internal notify-only topic for committed drift lifecycle transitions."""

_PORTFOLIO_ACCOUNTS_TOPIC_PREFIX = "portfolio.accounts."
"""WebSocket-visible topic family for committed account-state invalidations."""

_AMBIGUOUS_VERIFY_TIMEOUT_S = 15.0
"""Bound on a single venue lookup during ambiguous-submit verification.

The lookup runs while the engine's in-flight guard is held; an
unbounded venue call here would silently extend the UNKNOWN window. A
timed-out attempt counts as could-not-verify, never as absence.
"""

_CANCEL_READ_BACK_TIMEOUT_S = 8.0
"""Bound on reading an order back after an unclear cancel.

The command loop is serial, so an exit can wait behind this read, and it
has only the dispatch limit to leave. Without an answer the cancel stays
unresolved, and reconciliation settles it.
"""

_MISSING_ORDER_RECOVERY_MAX = 10
"""Maximum accepted/filled commands missing an orders row repaired per cycle."""

_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S = (2.0, 5.0, 10.0)
"""Verification schedule when the submit's response never came back.

The leading 2s is not politeness, it is correctness: the request may
have created an order microseconds ago and Kraken's open/closed
listings lag the write, so an immediate lookup could answer ``None``
for an order that exists. Two of those answers publish a REJECTED, so
the first read must not be taken before the venue can have caught up.
"""

_AMBIGUOUS_VERIFY_DELAYS_VENUE_ANSWERED_S = (0.0, 2.0, 5.0)
"""Verification schedule when the venue refused in words we cannot decode.

Neither half of the response-lost rationale survives here. The venue
answered synchronously and is healthy, so nothing is in flight to
materialize; and the order this failure can collide with — a duplicate
``cl_ord_id`` against an order left resting by an earlier outbox
delivery — has been on the book long enough to be listed. The first
lookup is therefore taken with no delay at all, which is what keeps
the sequential ``_order_handler`` from stalling a queued cancel behind
the common case. The later steps stay spaced because a venue that
answers ``None`` once still deserves the lag margin before the second
absence turns into a rejection.
"""

_EXEC_STREAM_BACKOFF_INITIAL_S = 1.0
"""Supervisor backoff after the first execution-stream death."""


_ORDER_TERMINAL_STATUSES = frozenset(
    {"closed", "filled", "canceled", "cancelled", "rejected", "expired", "failed"}
)


def _preserved_exchange_order_status(status: str) -> ExchangeOrderStatusEnum | None:
    """Map a persisted order status to ExchangeOrderStatusEnum without downgrading."""
    normalized = status.strip().lower()
    if normalized == "cancelled":
        return ExchangeOrderStatusEnum.CANCELED
    try:
        return ExchangeOrderStatusEnum(normalized)
    except ValueError:
        return None


def _classify_recovery_snapshot(snapshot: ExchangeOrderSnapshot) -> str:
    """Classify a venue order snapshot as terminal or open for recovery."""
    if snapshot.status in (
        ExchangeOrderStatusEnum.CLOSED,
        ExchangeOrderStatusEnum.FILLED,
        ExchangeOrderStatusEnum.CANCELED,
        ExchangeOrderStatusEnum.EXPIRED,
    ):
        return "terminal"
    return "open"


def _first_order_row_snapshot(
    order: OrderRequestData, snapshot: ExchangeOrderSnapshot
) -> ExchangeOrderSnapshot:
    """Return what the first ``orders`` row of an adopted order says.

    A snapshot built from the order's fills doesn't know the ordered size, so
    the request supplies it. The row starts as open even when the venue has
    already ended the order, because it has no filled quantity yet. The booked
    fill or the terminal closes it, and until then a restart recovers it.

    Args:
        order: The original order request.
        snapshot: The venue snapshot of the adopted order.

    Returns:
        The snapshot itself, or a copy with the size or the status replaced.
    """
    first = snapshot
    if not snapshot.amount_is_order_size:
        first = replace(first, amount=order.quantity, amount_decimal=str(order.quantity))
    if _classify_recovery_snapshot(snapshot) == "terminal":
        first = replace(first, status=ExchangeOrderStatusEnum.OPEN)
    return first


def _synthetic_order_snapshot(pending: PendingOrderState) -> ExchangeOrderSnapshot | None:
    """Build an open snapshot from tracked order state when no REST snapshot is held."""
    if not pending.exchange_order_id:
        return None
    try:
        side = OrderSideEnum(pending.request.side.lower())
        order_type = ExchangeOrderTypeEnum(pending.request.order_type.lower())
    except ValueError:
        return None
    amount = abs(float(pending.request.quantity))
    filled = max(0.0, pending.last_seen_cum_qty)
    return ExchangeOrderSnapshot(
        id=pending.exchange_order_id,
        client_order_id=pending.request.client_order_id,
        symbol=pending.request.instrument,
        side=side,
        type=order_type,
        amount=amount,
        price=pending.request.price,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=filled,
        remaining=max(0.0, amount - filled),
        timestamp=datetime.now(UTC).timestamp(),
        filled_reported=True,
    )


def _optional_trade_id_int(raw: str | int | None) -> int | None:
    """Parse an optional venue trade number stored as int or digit text."""
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw
    text = raw.strip()
    return int(text) if text.isdigit() else None


def _parse_fee_breakdown_payload(payload: str | None) -> list[ExecutionFeeBreakdown] | None:
    """Parse preserved JSON fee-breakdown items back into typed breakdown records."""
    if payload is None or not payload.strip():
        return None
    try:
        parsed = json.loads(payload)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, list):
        return None
    items: list[ExecutionFeeBreakdown] = []
    for entry in recorded_fee_entries(parsed):
        if not isinstance(entry, dict):
            return None
        asset = entry.get("asset")
        quantity_text = entry.get("quantity")
        if not isinstance(asset, str) or not asset.strip() or not isinstance(quantity_text, str):
            return None
        try:
            amount = Decimal(quantity_text)
        except InvalidOperation:
            return None
        if not amount.is_finite():
            return None
        items.append(
            ExecutionFeeBreakdown(
                asset=asset,
                quantity=float(amount),
                quantity_decimal=quantity_text,
            )
        )
    return items


def _idless_execution_key(size: float | None, price: float | None) -> tuple[float, float] | None:
    """Build a canonical rounded size-and-price dedup key for id-less executions."""
    if not is_positive_finite(size) or not is_positive_finite(price):
        return None
    assert size is not None and price is not None
    return (round(float(size), 12), round(float(price), 12))


def _execution_update_from_venue_event(
    event: VenueEventRow,
    order: OrderRequestData,
    exchange_order_id: str,
) -> ExecutionUpdate | None:
    """Build an ExecutionUpdate from a durable fill_observed event for backfill."""
    size = event.get("fill_size")
    price = event.get("fill_price")
    if (
        not isinstance(size, int | float)
        or not math.isfinite(size)
        or size <= 0
        or not isinstance(price, int | float)
        or not math.isfinite(price)
        or price <= 0
    ):
        return None
    try:
        side = OrderSideEnum((event.get("side") or order.side).lower())
        order_type = CORE_TO_EXCHANGE_ORDER_TYPE.get(
            order.order_type.lower()
        ) or ExchangeOrderTypeEnum(order.order_type.lower())
    except ValueError:
        return None
    fees = _parse_fee_breakdown_payload(event.get("payload_json"))
    return ExecutionUpdate(
        order_id=exchange_order_id,
        exec_type="trade",
        symbol=order.instrument,
        side=side,
        order_type=order_type,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=event.get("venue_timestamp") or event["timestamp"],
        cum_qty=event.get("cum_fill_size"),
        exec_id=event.get("exec_id"),
        trade_id=_optional_trade_id_int(event.get("trade_id")),
        last_qty=float(size),
        last_price=float(price),
        fee_usd_equiv=event.get("fee") if not fees else None,
        fees=fees,
    )


def _order_row_status_from_snapshot(snapshot: ExchangeOrderSnapshot) -> ExchangeOrderStatusEnum:
    """Map a venue snapshot status to the persisted orders-row status."""
    if snapshot.status == ExchangeOrderStatusEnum.CANCELED:
        return ExchangeOrderStatusEnum.CANCELED
    if snapshot.status == ExchangeOrderStatusEnum.EXPIRED:
        return ExchangeOrderStatusEnum.EXPIRED
    if _classify_recovery_snapshot(snapshot) == "terminal":
        return ExchangeOrderStatusEnum.CLOSED
    return ExchangeOrderStatusEnum.OPEN


_EXEC_STREAM_BACKOFF_CAP_S = 60.0
"""Backoff ceiling between execution-stream reconnect attempts.

Kept at the recon-loop period: even while the stream is down, every
fill is at most one recon cycle behind, so retrying the (cheap)
resubscribe more than once a minute buys nothing during a long outage.
"""

_EXEC_STREAM_JITTER_FRACTION = 0.2
"""Relative jitter applied to each supervisor backoff sleep.

Decorrelates reconnect attempts across executor instances after a
shared outage so the venue does not see synchronized resubscribe
bursts on recovery.
"""

_EXEC_STREAM_HEALTHY_RUNTIME_S = 300.0
"""Stream runtime above which the next death restarts backoff from initial.

Without the reset, a stream that lived for hours would inherit the
60s ceiling from an incident long resolved and sit dark a full minute
on its next blip.
"""

_HB_STREAK_ERROR_S = 600.0
"""Active death streak age that flips the heartbeat to ERROR.

Pages ~15 minutes before the 1500s ExecutorTaskDeadError ceiling would
crash the service anyway — the operator hears about persistent dying
while in-process respawn is still trying."""

_HB_RECON_WARN_S = 300.0
"""Reconciliation progress age that flips the heartbeat to WARNING.

Recon swallows its per-cycle failures by design (durable-state poison
must never crash-loop the supervisor), so it can fail forever WITHOUT
dying — death signals cannot see it. The progress clock can: ~4 failed
60s cycles or one wedged cycle."""

_HB_RECON_ERROR_S = 900.0
"""Reconciliation progress age that flips the heartbeat to ERROR.

Three full cycle budgets without one successful pass: the heal engine
(gap correctives, parked-UNKNOWN verification, accept-event retries) is
effectively down."""

_HB_INFLIGHT_WARN_S = 120.0
"""Order-command in-flight age that flips the heartbeat to WARNING.

A command wedged INSIDE its venue call never dies (the supervisor sees
no termination) and never stamps a progress clock — the only visible
signal is how long the current command has been in flight. Venue calls
are individually bounded well below this, so a two-minute in-flight age
means something upstream of those bounds is stuck."""

_HB_INFLIGHT_ERROR_S = 600.0
"""Order-command in-flight age that flips the heartbeat to ERROR."""

_HB_DEATHS_WARN = 2
"""Deaths within ONE active streak that flip the heartbeat to WARNING.

A single death that respawns clean stays HEALTHY — that is the P1-3
self-heal working as designed, not a page. Dying twice in the same
streak is a condition the operator should see building."""

_VENUE_RECON_FAILURE_HALT_THRESHOLD = 3
"""Consecutive reconciliation failures that recommend venue-scope halting."""

_VENUE_RECON_RECOVERY_THRESHOLD = 2
"""Consecutive periodic reconciliations the venue answered that end a halt.

Cycles are a minute apart, so two prove the venue answered throughout that
minute. One success can be a blip in an ongoing outage, and a restarted
executor starts with no success at all."""

_LIVE_HALT_RETRY_DELAY_S = 2.0
"""Pause before a held possible reduction repeats its live halt check."""

_LIVE_HALT_MAX_DEFERRALS = 30
"""Live halt checks a possible reduction may repeat before its refusal is final."""

_AMBIGUOUS_VERIFY_PER_CYCLE_MAX = 3
"""Fairness cap on parked-ambiguous verifications per recon cycle.

One verification can legitimately spend ~62s (retry sleeps plus three
bounded venue lookups), so an uncapped pass over many parked entries
would exceed the cycle timeout at the SAME prefix every cycle and starve
the tail forever. Three worst-case verifications (~186s) leave the 300s
cycle budget room for the rest of the pass; the index-based rotation
(``_ambiguous_rotation_offset``) guarantees forward progress through the
parked set regardless of entries getting popped mid-rotation — a
popped-identity resume pointer would silently fall back to prefix order
and re-starve the tail."""

_GHOST_ADOPT_PER_CYCLE_MAX = 5
"""Cap on ghost-order adoptions per recon cycle.

Each adoption finalizes acceptance (durable write + publish) and may
route a terminal snapshot through the disappeared-order reconciler;
five per cycle bounds the added cycle time while the set shrinks as
adoptions land — no rotation needed."""

_DISPATCHED_VERIFY_PER_CYCLE_MAX = 3
"""Fairness cap on dispatched-command venue verifications per cycle.

Same budget rationale as ``_AMBIGUOUS_VERIFY_PER_CYCLE_MAX``: each
verification is one bounded venue lookup, and index rotation
(``_dispatched_rotation_offset``) guarantees tail progress."""

_DISPATCHED_VERIFY_MIN_AGE_S = 120.0
"""Minimum command age before the dispatched-verification sweep acts.

Two recon intervals: gives the lifecycle fold and the ghost-adoption
sweep a chance to resolve the command from durable evidence or the
open-orders snapshot first, and comfortably exceeds the dispatch TTL
so no in-flight frame is still legitimately pending."""

_DISPATCHED_ALERT_MAX_AGE_S = 86400.0
"""Older unresolved commands are only logged, so a restart can't alert for each of them."""

_ABSENCE_REJECT_MAX_AGE_S = 3600.0
"""Command age beyond which venue absence stops being authoritative.

Venue closed-order endpoints have bounded lookback, so an old order
can be reported absent while it actually existed (and filled). Older
commands get WARN-only escalation, never an auto-REJECT."""

_GHOST_FOREIGN_WARNED_MAX = 512
"""LRU bound on the warned-foreign-order cid set (process-memory cap)."""

_GAP_FEE_DEFERRAL_MAX = 5
"""Recon cycles a fill-gap corrective may defer on a missing fee source.

Transient failures (transport, fills-page lag) heal within a cycle or
two; a fills page whose entries AGED OUT never heals — an unbounded
deferral would hold the terminal projection and the engine's intent
forever. Past the cap the corrective emits fee-less with a CRITICAL
manual-reconcile signal."""

_GAP_LATER_FILLS_MAX = 2
"""Recon cycles a fill-gap corrective may wait for a snapshot as new as its fills.

Normally the next cycle reads both again and they agree. If a venue never lets
them agree, the position must not stay wrong for the sake of its price. Cycles
that waited for the fee count as well: the engine gives up on an order after
``TERMINAL_FILL_TIMEOUT_SECONDS``, whatever the order waits for."""

_GapResult = Literal["emitted", "no_gap", "deferred", "skipped"]
"""Outcome of one fill-gap reconciliation attempt.

``deferred`` means a TRANSIENT fee-source failure blocked an emission
whose stable exec id would otherwise freeze fee-less — terminal paths
must NOT pop the pending entry on it, or the retry never happens.
``skipped`` is the documented permanent no-price skip (terminal still
emits); ``emitted`` is asserted from the COMMITTED watermark (advanced
only on publish success), so a swallowed corrective publish failure
also reports ``deferred``; ``no_gap`` is the ordinary clean outcome."""

_PortfolioReconciliationKey = tuple[str, str, str, str, int]
_SpotPrecisionEvidenceWork = tuple[SQLAlchemyRepository, VenueAccountAttemptRow]


@dataclass(frozen=True)
class _RecoveryWatermarks:
    """Quantity, fee and identity evidence shared by recovery and adoption."""

    last_seen_cum_qty: float
    last_recorded_cum_qty: float
    fill_rows: list[VenueEventRow]
    published_fees: dict[str, float]
    published_exec_ids: set[str]
    blocked_reason: str | None = None
    needs_execution_backfill: bool = False


@dataclass(frozen=True)
class _SpotAnchorCursorCapture:
    """The observer's H0 account-history tip read, bracketed for the anchor chain.

    ``requested_at`` and ``observed_at`` are the conservative endpoints of the
    ``account/history`` tip read taken BEFORE the watermark capture, so the
    anchor's ten-instant chain has ``observed_at`` at or before the watermark's
    ``as_of``. It travels in memory only, alongside the boundary, and is ``None``
    whenever the account is already anchored, the venue lacks the account-history
    contract, or the read failed — in every case the bootstrap is simply skipped.
    """

    tip: VenueAccountHistoryTip
    requested_at: datetime
    observed_at: datetime


@dataclass(frozen=True)
class _SpotHistoryTipCapture:
    """The anchored account's pre-watermark ``H_E`` tip read plus its anchor row.

    The inverse of ``_SpotAnchorCursorCapture``: captured only when the scope
    already holds a sealed anchor, it pins the range certificate's upper bound
    ``H_E`` BEFORE the watermark capture so the post-evidence confirming
    re-read brackets the balance, position, witness, and fill-leg reads.
    ``anchor_item_id`` is the anchor's parsed ``H_anchor`` venue cursor value
    (the exclusive lower bound of the range read). It travels in memory only
    and is ``None`` whenever the account is unanchored, the venue lacks the
    account-history contract, the anchor cursor value is not a positive item
    id, or the read failed — the cycle then carries no range evidence at all.
    """

    anchor: SpotReconciliationAnchorRow
    anchor_item_id: int
    tip_item_id: int


@dataclass(frozen=True)
class _SpotAnchorBalanceReads:
    """The bootstrap's two whole-balance reads, each with its reserved funds.

    ``state_row`` is the persisted observer attempt (the first read), parsed into
    exact ``balances_1`` and ``reserved_1``. ``balances_2`` and ``reserved_2``
    are the reconciliation-time re-read; ``reserved_2`` is ``None`` when that
    read did not report a reservation for every currency, which the pure
    bootstrap refuses rather than assume zero.
    """

    state_row: VenueAccountStateRow
    balances_1: dict[str, Decimal]
    reserved_1: dict[str, Decimal]
    venue_raw: bool
    balances_2: dict[str, Decimal]
    reserved_2: dict[str, Decimal] | None
    second_request_started_at: datetime
    second_request_completed_at: datetime


@dataclass(frozen=True)
class _SpotAnchorOwnedWitness:
    """The owned-order population and the owned witness outcome built against it."""

    population: SpotOwnedOrderPopulation
    witnesses: WitnessOutcome


@dataclass(frozen=True)
class _PortfolioReconciliationWork:
    """Immutable identity, capability, and boundary from one account snapshot.

    ``boundary`` is the pre-balance execution-watermark evidence captured in
    the SAME observation cycle, or ``None`` when no genuine capture exists
    (paper accounts, watermark read failure). It travels in memory only:
    crash-recovery re-evaluations rebuilt without a live boundary pass
    ``None`` and honestly stay incomplete rather than fabricating one.
    ``cursor_capture`` is the pre-watermark ``H0`` tip read for an unanchored
    account, or ``None`` when no spot-anchor bootstrap will be attempted.
    ``history_capture`` is the anchored inverse: the complete venue
    history-range certificate evidence gathered in the same cycle, or
    ``None`` when the account is unanchored or any evidence read degraded —
    dispatch then keeps today's honestly uncertified boundary.
    """

    state_id: int
    identity: _PortfolioReconciliationKey
    position_capability: CapabilityStatus
    boundary: SpotReplayBoundaryCapture | None
    cursor_capture: _SpotAnchorCursorCapture | None
    history_capture: SpotHistoryRangeCapture | None


@dataclass(frozen=True)
class _FillSummaryResolution:
    """Resolved fill-summary state for a corrective fill decision."""

    fill_price: float | None
    summary: OrderFillSummary | None
    summary_unusable: bool


@dataclass(frozen=True)
class _FillAccounting:
    """Durable and cumulative-fee accounting derived from one fill frame."""

    is_fill_frame: bool
    durable_size: float
    durable_fee: float
    frame_cum_fee: float | None
    frame_cum_fee_asset: str


@dataclass(frozen=True)
class _OrderTerminalSpec:
    """Inputs for building a durable ``order_terminal`` venue-event row."""

    exchange_name: OrderExchange
    instrument: str
    exchange_order_id: str
    client_order_id: str
    status: str
    proven_cum: float | None


@dataclass(kw_only=True)
class _RecoveredFillUpdate(ExecutionUpdate):
    """A replay of a durable row whose fee amount and currency are already resolved."""

    recorded_fee: tuple[float, str]


_COMMAND_TERMINAL_STATUSES = frozenset(
    {
        TradeCommandStatusEnum.FILLED.value,
        TradeCommandStatusEnum.CANCELLED.value,
        TradeCommandStatusEnum.EXPIRED.value,
        TradeCommandStatusEnum.REJECTED.value,
        TradeCommandStatusEnum.FAILED.value,
    }
)

_LIVE_TRADING_MODE_KEY = "live_trading_mode"
_LIVE_TRADING_HALTED = "halted"
_LIVE_TRADING_REDUCE_ONLY = "reduce_only"
_LIVE_TRADING_ENABLED = "enabled"
_LIVE_TRADING_UNAVAILABLE = "__unavailable__"
"""Sentinel returned when the mode cannot be read authoritatively.

Distinct from a genuine ``halted`` value so the interlock can surface
``live_trading_mode_unavailable`` (an infrastructure incident: no
settings service, a timed-out or errored read, a missing row, or an
unrecognized value) separately from a deliberate operator ``halted``.
Both block — the sentinel is never a permitted mode — but the reason
tells the two apart. Never stored; not one of the three valid modes.
"""
_LIVE_TRADING_MODE_READ_TIMEOUT_S = 2.0
"""Bound on the per-submit fresh read of ``live_trading_mode``.

The interlock reads the setting straight from the database on every
non-paper submit (the ZMQ-refreshed cache is best-effort — a lost
``system.settings`` broadcast would leave a kill-switch stale). A
wedged database must not starve the serialized per-wallet handler and
its queued cancels, so the read is time-boxed and a timeout fails
closed to blocked.
"""
_INTERLOCK_REASON_HALTED = "live_trading_halted"
_INTERLOCK_REASON_REDUCE_ONLY = "live_trading_reduce_only_unavailable"
_INTERLOCK_REASON_MODE_UNAVAILABLE = "live_trading_mode_unavailable"
_REDUCTION_RETRYABLE_CODES = LIVE_HALT_RETRYABLE_CODES | {
    _INTERLOCK_REASON_MODE_UNAVAILABLE,
    LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
}
_INTERLOCK_REASON_BY_MODE = {
    _LIVE_TRADING_HALTED: _INTERLOCK_REASON_HALTED,
    _LIVE_TRADING_REDUCE_ONLY: _INTERLOCK_REASON_REDUCE_ONLY,
    _LIVE_TRADING_UNAVAILABLE: _INTERLOCK_REASON_MODE_UNAVAILABLE,
}
_INTERLOCK_BLOCKED_EVENT_TYPE = "order_interlock_blocked"
_INTERLOCK_REFUSAL_ERROR_CODES = LIVE_SUBMIT_REFUSAL_CODES | {PROTECTIVE_DISPATCH_EXPIRED}
_SUBMIT_PROOF_RETRY_DELAY_S = 0.05

_RECON_CYCLE_TIMEOUT_S = 300.0
"""Bound on one full reconciliation cycle INCLUDING lock acquisition.

A hung venue call inside the cycle used to hold ``_recon_lock`` forever,
wedging both the 60s periodic loop and the stream supervisor's
post-reconnect heal. Five times the cycle period: a legitimate cycle is
bounded far lower by the venue clients' own timeouts, and a cancelled
cycle is safely recomputed next period (correctives carry stable
synthetic ids)."""

_ACCOUNT_OBSERVE_INTERVAL_S = 240.0
"""Cadence of the venue account-truth observer (PnL Phase 3).

Account state changes slowly; ~4 min keeps every state comfortably inside its
``_ACCOUNT_FRESHNESS_CEILING_S`` window while staying well under Kraken's REST
pressure. Independent of the 60s order-reconciliation cycle."""
_MARGIN_CASH_INTERVAL_S = 200.0
"""Start-to-start Kraken cash cadence including the mandatory settlement wait."""
_MARGIN_CASH_REFRESH_DELAY_S = 10.0
"""Leave the key idle after an inconclusive poll before one fresh observation."""
_ACCOUNT_FRESHNESS_CEILING_S = ACCOUNT_FRESHNESS_CEILING_S
"""Authority window stamped on a freshly observed account balance. Past this
the read layer demotes an ``observed`` row to ``stale`` rather than serving it
as live truth. Sourced from
:data:`snapper.application.portfolio.account_status.ACCOUNT_FRESHNESS_CEILING_S`
so the observer's stamp and every read-side reconstruction share one literal."""
_ACCOUNT_FETCH_TIMEOUT_S = 15.0
"""Per-call bound on a native balance/position read. A wedged venue call is
recorded as an ``error`` observation (last-good retained, stale-visible) and
never blocks the observer loop or the order-reconciliation cycle."""
_NATIVE_INVENTORY_TICKER_TIMEOUT_S = 1.0
"""Single total timeout across one observer cycle's display-only ticker mark query."""
_MARGIN_LEDGER_OBSERVE_TIMEOUT_S = 30.0
"""Bound on one Kraken margin-ledger observation pass.

The pass is a handful of private reads after the account snapshot is already
durable. The bound keeps a wedged Ledgers call from holding the observer
loop."""
_PORTFOLIO_RECONCILIATION_TIMEOUT_S = 60.0
"""Bound on the complete observer-side portfolio reconciliation branch."""
_UNRECORDED_ORDER_TERMINAL_LIMIT = 1_000
"""Bound on the executor's retry map of confirmed terminals not yet recorded.
When it is full, the oldest entry is dropped with a critical log and the WARN
drop metric/log; the map lives in memory only, so a restart loses it and the
enqueue-time critical log is the trace."""
_SPOT_ANCHOR_HISTORY_LIMIT = 100
"""Page size for the anchor bootstrap's account-history tip reads (OQ-3). The
local execution tip must be on the page or the bootstrap refuses, so the page
must reach back to the sealed prefix; 100 covers a quiescent account's tail."""
_SPOT_HISTORY_TIP_LIMIT = 1
"""Page size for the anchored range capture's H_E and confirming tip reads.
Only the tip item id matters there — the certified rows come from the ASC
range walk — so the smallest faithful page suffices."""
_SPOT_PRECISION_EVIDENCE_TIMEOUT_S = 3.0
"""Bound on one detached balance-precision persistence observation."""
_ACCOUNT_UNEXPECTED_BALANCE_CAPABILITY_MSG = (
    "balance reader returned data under a non-observable capability"
)
_ACCOUNT_UNEXPECTED_POSITION_CAPABILITY_MSG = (
    "position reader returned data under a non-observable capability"
)

_TASK_DEATH_ESCALATION_CEILING_S = 1500.0
"""Death-streak ceiling after which a supervised loop escalates.

When a task keeps dying for this long without a healthy run, in-process
respawn has proven insufficient and the supervisor raises
``ExecutorTaskDeadError`` out of ``start()`` so the launcher rebuilds a
FRESH service instance (safe since recovery-time corrective fills).
INVARIANT: strictly greater than the launcher's ``_TOTAL_RESET_UPTIME_S``
(1200s) — a ceiling-driven death therefore always presents as a
long-healthy run to the launcher, resetting its restart budget, so this
path yields an unbounded slow restart-and-retry cadence that self-heals
when the cause clears, never a permanent park (publisher dark-feed
precedent)."""

_ADOPTED_REARM_REASON = ORDER_STATUS_REASON_ADOPTED
"""Local alias for the shared #155 re-arm reason (see core.types)."""

_SEEN_EXEC_IDS_MAX = 10_000
"""Bound of the executor-level seen-exec-id LRU (mirrors the engine's
apply_fill LRU). At one fill per second this covers ~3 hours of
lookback — far beyond any venue replay window — while capping memory.
"""

_RETIRED_PENDING_MAX = 256
"""Most closed live terminals kept for a REST cancel result that arrives late."""

_FILL_LOCK_RESOLVE_ATTEMPTS = 3
"""Times one execution frame is correlated again after its holder changed.

A frame that waited on the fill lock while tracking was replaced is
correlated again. Repeated changes are not expected; after this many the
frame is kept as an unresolved fill with a critical alert, never dropped.
"""

_CORRECTIVE_PRICE_TOLERANCE = 0.1
"""How far the price of a missing fill may be from the order's average, as a share of it.

The venue rounds its average. That error grows when the missing part is tiny, so a
price beyond this is noise and not a fill.
"""

_RECOVERY_PROOF_READ_TIMEOUT_S = 10.0
"""Bound on one read of both durable planes when a blocked recovery retries its proof.

The pre-check runs without the order's fill lock, and so does a read that
times out, so a degraded database cannot stall live fills for the order.
"""

_ORPHAN_MAX_FRAMES_PER_ORDER = 256
"""Most execution frames buffered for one venue order id before its ack.

An order that walks the book can fill in many trades before the venue
acknowledges the submit, and every one of them must be booked, so the
orphan buffer keeps a list per order. The TTL bounds it in time; this
cap bounds one order's list in count. At the cap the oldest frame is
dropped, counted and logged: a later cumulative frame still carries its
quantity, and a last-quantity-only frame is left to reconciliation.
"""

_ORPHAN_UNANSWERED_SUBMIT_TTL_S = 300.0
"""How long early frames are kept while a submit has no venue order id yet.

Until the venue answers, or a lookup by client id finds the order, nothing says
which order such a frame belongs to. A submit can take 30 s to fail, its inline
lookups another 62 s, and one or two reconciliation rounds (60 s each) may fail
before adoption succeeds. Five minutes keeps early fills buffered across that
window; a fill dropped before adoption is booked from the order snapshot later,
without its own exec id and without the venue's list of fees.
"""

_UNMATCHED_FILL_NOTICE_PAUSES_S = (0.0, 60.0, 300.0)
"""Pause before each copy of the notice about one dropped fill.

The notifier may start later than the executor, and a bus frame can be lost.
The notifier stores one alert per order, so further copies change nothing.
"""

_UNMATCHED_FILL_READ_TIMEOUT_S = 10.0
"""Longest read of the booked fills before a dropped fill is reported unchecked."""


_STOP_TYPED_EXCHANGE_ORDER_TYPES = frozenset(
    {ExchangeOrderTypeEnum.STOP_LOSS, ExchangeOrderTypeEnum.STOP_LOSS_LIMIT}
)
"""Wire order types that REQUIRE a trigger price on submit (#156)."""


def _exchange_order_request_from_core(
    order: OrderRequestData, wallet_public_id: str
) -> ExchangeOrderRequest:
    """Translate a CORE-vocabulary order request into the venue wire contract.

    The durable plane (trade_commands, ``OrderRequestData``) speaks CORE
    (``market``/``limit``/``stop``/``stop_limit``); venue SDKs speak
    ``ExchangeOrderTypeEnum`` wire values (``stop-loss``/...). The bare
    ``ExchangeOrderTypeEnum(value)`` cast this replaces only worked
    because the two vocabularies coincide on market/limit — for stop
    types it raised an opaque ValueError (#156). Raising HERE, before
    any network send, is provably-not-placed, so the caller's generic
    definitive-reject branch (publish REJECTED + durable
    ``order_rejected`` event) is the correct disposition.

    Raises:
        ValueError: When the core order type has no wire mapping, or a
            stop-typed order carries no ``stop_price`` (redispatched
            legacy frames must not reach the venue half-formed).
    """
    wire_type = CORE_TO_EXCHANGE_ORDER_TYPE.get(order.order_type)
    if wire_type is None:
        raise ValueError(
            f"order {order.client_order_id}: core order type {order.order_type!r} "
            f"has no exchange wire mapping — vocabulary error, definitive reject"
        )
    if wire_type in _STOP_TYPED_EXCHANGE_ORDER_TYPES and order.stop_price is None:
        raise ValueError(
            f"order {order.client_order_id}: stop-typed order ({order.order_type}) "
            f"without stop_price — refusing half-formed venue submit, definitive reject"
        )
    return ExchangeOrderRequest(
        symbol=order.instrument,
        side=OrderSideEnum(order.side),
        type=wire_type,
        amount=float(order.quantity),
        price=float(order.price) if order.price else None,
        stop_price=float(order.stop_price) if order.stop_price else None,
        client_order_id=order.client_order_id,
        signaled_at=order.signaled_at,
        leverage=order.leverage,
        reduce_only=order.reduce_only,
        post_only=order.post_only,
        wallet_public_id=wallet_public_id,
        operator_public_id=order.operator_public_id,
    )


def _closes_in_quote_fees(order: OrderRequestData, exchange_name: OrderExchange) -> bool:
    """Decide whether an order should pay its fee in the quote asset.

    Kraken charges a spot sell in the sold asset by default. Selling a whole
    position then leaves nothing to pay the fee with, so the close can end
    short. With leverage, the fee would come from coins that don't belong to
    the position, and its profit would stay incomplete. That holds for an
    order of the engine, of a plan and of the owner alike. Kraken treats the
    flag as a preference, not a guarantee.

    Args:
        order: The order about to be submitted.
        exchange_name: Executor venue.

    Returns:
        True for a Kraken spot sell, with or without leverage.
    """
    return exchange_name == ExchangeEnum.KRAKEN and order.side == TradeSideEnum.SELL


_WORKING_VENUE_STATUSES = frozenset(
    {
        ExchangeOrderStatusEnum.PENDING,
        ExchangeOrderStatusEnum.OPEN,
        ExchangeOrderStatusEnum.PENDING_NEW,
        ExchangeOrderStatusEnum.NEW,
        ExchangeOrderStatusEnum.PARTIALLY_FILLED,
    }
)
"""Venue statuses that prove an order can still fill."""


class ExecutorTaskDeadError(RuntimeError):
    """A supervised executor loop kept dying past the escalation ceiling.

    Raised out of the loop supervisor so it propagates through
    ``start()``'s gather: siblings get cancelled, the exchange client
    disconnects, the crash-path ``stop()`` closes ZMQ, and the launcher's
    task-completion handler resolves FAILED and schedules a fresh-instance
    restart through the watchdog.
    """


class _TerminalRecoveryReviewError(ValueError):
    """A durable row that recovery cannot rebuild without inventing order data."""


def _terminal_recovery_types(order: OrderRow) -> tuple[OrderRow, ExchangeOrderTypeEnum]:
    """Normalize legacy rows for a recovery-only request and its venue update.

    Args:
        order: Active row carrying a core or legacy venue order type.

    Returns:
        The row in core vocabulary and the original venue type.

    Raises:
        _TerminalRecoveryReviewError: The venue type has no core equivalent.
            Recovery fails closed for operator review instead of rebuilding
            the request as a different order type.
    """
    stored = order["order_type"]
    wire = CORE_TO_EXCHANGE_ORDER_TYPE.get(stored) or ExchangeOrderTypeEnum(stored)
    core = EXCHANGE_TO_CORE_ORDER_TYPE.get(wire.value)
    if core is None:
        raise _TerminalRecoveryReviewError(
            f"venue order type {wire.value} has no core equivalent for terminal recovery"
        )
    return {**order, "order_type": core}, wire


class _SyntheticTerminal(ExecutionUpdate):
    """A poll or durable replay that cannot confirm a private stream report."""


@dataclass
class PendingOrderState:
    """Per-order executor state for tracking orders through their lifecycle.

    Consolidates request data, DB identifiers, and cumulative fill tracking
    into a single model. Used by the executor base for persistence and
    delta fill computation.

    Attributes:
        request: Original order request data.
        db_order_id: Database row ID from _log_order_to_db (for status updates).
        order_public_id: Logical order identity (for execution inserts).
        instrument_public_id: Stable logical instrument identity across symbol renames.
        exchange_order_id: Exchange-assigned order ID (set after ACK).
        last_seen_cum_qty: COMMITTED cumulative — what has actually been
            published to the engine; advanced only on publish success.
        last_recorded_cum_qty: DURABLE cumulative — the highest
            cum_fill_size successfully written to venue_events for this
            order; advanced on record success (even when the subsequent
            publish fails). The durable fill_size of each new row is the
            gap from THIS watermark, so additive checkpoint replay always
            sums to venue truth regardless of which prior step failed.
        submit_ambiguous: True when the submit failed ambiguously (the
            venue MAY have the order); the entry is parked pending
            venue verification instead of being rejected.
        acceptable_until: Monotonic time until which the venue may still
            accept a submit that got no answer. Zero when nothing is waiting.
        unknown_published: True once the single UNKNOWN order event has
            been published for this entry (guards duplicate publishes
            across recon touches).
        adoption_refused: True when the last adoption was refused because our
            own ``orders`` row contradicts the venue.
        accept_event_pending: True when the order was accepted by the
            venue but the durable order_accepted venue event failed to
            persist; the recon loop retries the write until it sticks.
        execution_backfill_pending: True when ``_ensure_order_row`` repaired
            missing ``orders`` IDs while ``_backfill_missing_executions``
            could not persist every prior durable fill; retried before the
            ``orders`` row can close.
        last_recorded_fee: DURABLE fee watermark PER CURRENCY: the fee
            attributed into venue_events rows so far, keyed by fee
            asset (scalar watermarks would subtract USD-equivalent
            per-fill fees from an EUR cumulative commission). Each
            cumulative-frame row's fee is the SIGNED delta from this
            currency's entry (negative = maker rebate; a nonnegative
            clamp would silently drop rebates); advanced with the
            durable write like ``last_recorded_cum_qty``. Attaching the
            full snapshot commission to every poll delta used to
            multi-charge partial fills (#145 P2-5).
        last_published_fee: PUBLISHED cumulative fee watermark — what
            the engine has actually been charged; advanced only on
            publish success, mirroring ``last_seen_cum_qty``. The
            published fee delta anchors HERE. A cumulative fee can
            cover earlier unpublished quantities, while a Kraken
            stream fee belongs to one trade. Replay recorded
            trades on every venue before calculating the next delta.
            BOTH fee watermarks track per-currency
            fee-attributed-so-far across BOTH attribution channels:
            cumulative frames (``cum_fee``) SET the currency's entry to
            the venue cumulative (signed — rebates can shrink it; stale
            replays are dropped by the exec-id/cum guards, not by a
            clamp) and per-fill frames ADD onto their asset's entry — a
            cumulative corrective landing after per-fill live fees must
            charge only the same-currency remainder, never re-charge
            what the live frames already attributed.
        breaker_open_pending: True when a breaker-open submit's durable
            disposition (order_breaker_open event + command FAILED CAS +
            REJECTED publish) could not complete; the recon loop reruns
            the sequence until it sticks — intent must never release
            before the durable terminal (#145 P2-5 §2d).
        adopted_accept_publish_pending: True when an adoption-shaped
            ACCEPTED publish (``reason="adopted"``, the running
            engine's only re-arm signal, #155) failed; the recon loop
            retries the publish and clears the flag on success —
            without the clear, periodic republish would keep
            refreshing the engine's in-flight window and starve the
            timeout valve.
        open_row_projected: True once a lifecycle acknowledgement advanced
            the order row to OPEN; guards SCD2 version churn from repeated
            resting-order status frames.
        fill_lock: Serializes fill booking for this order across the live
            stream task and the recon task — dedupe gate, delta build,
            durable write, publish, and committed-cumulative advance form
            one atomic section (see ``_book_correlated_fill``). Lifecycle
            is tied to the entry itself, so the lock vanishes with the
            order and cannot leak.
        lookup_lock: Lets one lookup at a time decide what became of an
            ambiguous submit. Two at once could reject and accept the same order.
        confirmed_requested_cancel: Venue-confirmed cancel awaiting evidence
            or projection. Native Futures reconciliation retries it directly.
        terminal_filled_quantity: Highest terminal fill already published, in venue units.
        terminal_review_at: Earliest reconciliation allowed to close a weak live terminal.
        review_unanswered: No venue read of a Futures review has settled it yet.
        kept_reported_fill: Highest reported quantity that is stored, so that a
            restart still knows it.
        review_unread: No venue read has succeeded since this review started, or
            the last one failed.
        review_deadline: Fixed end of a Futures review. It waits for the first
            venue read, so an outage or a restart alone never closes an order.
        inferred_fill: Final fill that the last inferred venue read showed.
        inferred_fill_since: Monotonic time of the first read with that fill.
        recovery_failed: A failed registration must return queued frames to the orphan buffer.
        held_because: Code of the refusal that last held a possible reduction back.
        cancel_reported_filled: Active cancel-fill floor holding a confirmed
            cancel until local bookings catch up (set to
            ``cancel_proven_filled`` once a venue-proven final total exists, or
            to ``cancel_unproven_filled`` while only an unproven or conflicting
            positive observation exists).
        cancel_proven_filled: Final cumulative fill proven by a confirmed cancel
            response, clean status read-back, or authoritative stream terminal,
            retained across held-cancel retries so ``order_terminal`` records
            the venue-proven total and superseding any earlier unproven
            conflicting hold.
        cancel_unproven_filled: Highest unproven or conflicting filled quantity
            observed on a cancel reply, kept separate from
            ``cancel_proven_filled`` so a subsequent authoritative terminal
            can supersede it cleanly instead of latching permanently.
        cancel_event_held: True while a confirmed cancel's ``CANCELLED`` event
            is withheld because fills were not yet booked. Native Futures
            reconciliation publishes it once the cancel can finish.
        cancel_fill_escalated: True once native Futures reconciliation raised
            the critical alert for a cancel fill that no corrective can book.
        recovered: True when the request was rebuilt from the Order row,
            which carries no strategy tag.
        terminal_row_projection: Result of projecting durable terminal evidence
            onto the Order row. Missing persistence configuration blocks retries.
        stream_terminal_pending: First cancellation or expiry on the execution path,
            or one held behind queued fills. Keep its status for retries while
            merging cumulative quantities separately.
        stream_terminal_seen: A private stream terminal arrived independently of REST.
        terminal_published: Whether the stream or REST notification covered the current target.
        oneshot: Whether the order belongs to a one-shot journal. An unresolved
            Kraken lookup leaves this as None and uses exact fill deltas until
            the next lookup can classify the order.
        published_exec_ids: Recovered and live publication evidence kept
            with the order so a cache eviction cannot hide a published fill.
        recovery_blocked: Why recovery could not prove the published prefix
            by execution ID. While set, nothing more publishes for the order:
            no replay, no corrective, and live fills are only recorded.
        recorded_plane_unread: True while the block exists because the durable
            fill rows could not be read. The recorded quantity is then unknown,
            so live fills are kept as unresolved frames instead of recorded.
        recorded_exec_ids: Execution IDs that have a durable fill row. A
            blocked order does not record a redelivered fill a second time.
        has_idless_recorded_fills: True when durable fill history contains an
            id-less fill row, so blocked delta-only fills stay unresolved
            instead of synthesizing an additive cumulative.
        published_total_record: Filled quantity on the order row at startup
            recovery. Only a successful publish writes it, so it is an
            independent record of the published total that the executions
            plane must explain. None when no such record was read.
        unpublished_fees: Recorded fees by execution ID awaiting replay. Kraken can
            send the same fill again with other fee fields than the first time,
            but the retry must keep the recorded amount and asset.
        unpublished_fills: Live frames or recovered rows in durable
            order on every venue, including proven later rows that advance quantity once
            earlier gaps are replayed.
    """

    request: OrderRequestData
    db_order_id: int | None = field(default=None)
    order_public_id: str | None = field(default=None)
    instrument_public_id: str | None = field(default=None)
    exchange_order_id: str | None = field(default=None)
    last_seen_cum_qty: float = field(default=0.0)
    last_recorded_cum_qty: float = field(default=0.0)
    last_recorded_fee: dict[str, float] = field(default_factory=dict)
    last_published_fee: dict[str, float] = field(default_factory=dict)
    submit_ambiguous: bool = field(default=False)
    acceptable_until: float = field(default=0.0)
    unknown_published: bool = field(default=False)
    adoption_refused: bool = field(default=False)
    accept_event_pending: bool = field(default=False)
    execution_backfill_pending: bool = field(default=False)
    breaker_open_pending: bool = field(default=False)
    interlock_blocked_pending: bool = field(default=False)
    interlock_blocked_reason: str = field(default=_INTERLOCK_REASON_MODE_UNAVAILABLE)
    live_halt_deferrals: int = field(default=0)
    held_because: str | None = field(default=None)
    adopted_accept_publish_pending: bool = field(default=False)
    open_row_projected: bool = field(default=False)
    fill_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    lookup_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    confirmed_requested_cancel: OrderCancelData | None = field(default=None)
    terminal_filled_quantity: float = 0.0
    terminal_review_at: float | None = None
    review_unanswered: bool = False
    review_unread: bool = False
    review_deadline: float | None = None
    inferred_fill: float | None = None
    inferred_fill_since: float = 0.0
    recovery_failed: bool = False
    recovered: bool = field(default=False)
    terminal_row_projection: Literal["pending", "blocked"] | ExchangeOrderStatusEnum = "pending"
    stream_terminal_pending: ExecutionUpdate | None = None
    stream_terminal_seen: bool = False
    terminal_published: bool = False
    oneshot: bool | None = None
    unpublished_fees: dict[str, tuple[float, str]] = field(default_factory=dict)
    unpublished_fills: dict[str, ExecutionUpdate | VenueEventRow] = field(default_factory=dict)
    published_exec_ids: set[str] = field(default_factory=set)
    recovery_blocked: str | None = None
    recorded_plane_unread: bool = False
    recorded_exec_ids: set[str] = field(default_factory=set)
    has_idless_recorded_fills: bool = False
    published_total_record: float | None = None
    cancel_reported_filled: float = 0.0
    cancel_proven_filled: float | None = None
    cancel_unproven_filled: float = 0.0
    kept_reported_fill: float = 0.0
    cancel_event_held: bool = False
    cancel_fill_escalated: bool = False

    @property
    def unknown_reason(self) -> str | None:
        """Why the order is still unknown, when more is known than silence.

        Returns:
            ``ORDER_STATUS_REASON_ROW_CONFLICT`` when adoption was refused, else ``None``.
        """
        return ORDER_STATUS_REASON_ROW_CONFLICT if self.adoption_refused else None

    def remember_terminal(
        self, execution: ExecutionUpdate, *, private_stream: bool = True
    ) -> ExecutionUpdate:
        """Keep the original terminal status independently of later quantities.

        Args:
            execution: Cancellation or expiry received on the execution path.
            private_stream: Whether the executor's execution path is a private
                venue stream. A polling venue emits REST reads on that path.

        Returns:
            The first terminal frame, with the requested cancellation status
            if REST confirmed it first. Only private stream frames count as
            independent confirmation of the requested cancel.
        """
        if private_stream and not isinstance(execution, _SyntheticTerminal):
            self.stream_terminal_seen = True
        if self.stream_terminal_pending is None:
            if self.confirmed_requested_cancel is not None and execution.exec_type == "expired":
                execution = replace(
                    execution, exec_type="canceled", order_status=ExchangeOrderStatusEnum.CANCELED
                )
            self.stream_terminal_pending = execution
        return self.stream_terminal_pending

    def awaiting_terminal_review(self) -> bool:
        """Check the review interval without consuming a due retry.

        A proven final quantity, or a reported fill that is not booked yet,
        ends the wait so reconciliation acts at once.

        Returns:
            Whether the review interval still prevents terminal projection.
        """
        return (
            self.terminal_review_at is not None
            and time.monotonic() < self.terminal_review_at
            and self.cancel_proven_filled is None
            and covers_fill_quantity(self.last_seen_cum_qty, self.cancel_reported_filled)
        )

    def may_retry_review_read(self) -> bool:
        """Check whether a due review may wait for another venue read.

        Returns:
            True until the fill timeout, counted from the cancel, has passed.
        """
        return (
            self.terminal_review_at is not None
            and time.monotonic() - self.terminal_review_at
            < TERMINAL_FILL_TIMEOUT_SECONDS - TERMINAL_REVIEW_SECONDS
        )

    def start_native_review(self, elapsed_s: float = 0.0) -> None:
        """Start the review of a Futures order and fix its end once.

        Args:
            elapsed_s: Time since the end of the order was recorded, after a restart.
        """
        now = time.monotonic()
        if self.review_deadline is None:
            self.review_unanswered = True
            self.review_unread = True
            self.review_deadline = (
                now + TERMINAL_FILL_TIMEOUT_SECONDS - TERMINAL_REVIEW_SECONDS - max(elapsed_s, 0.0)
            )
        if self.terminal_review_at is None:
            self.terminal_review_at = now + TERMINAL_REVIEW_SECONDS

    def note_venue_read(self, *, answered: bool = True) -> None:
        """Count a venue answer, and leave time for another one after the first.

        After an outage or a restart the first answer can be stale. It must not
        close the order by itself because the end of the review has passed. A
        failed read starts such an outage, also after earlier answers.

        Args:
            answered: Whether the venue said something about the fills.
        """
        if not answered:
            self.review_unread = True
        elif self.review_unread and self.review_deadline is not None:
            self.review_unread = False
            self.review_deadline = max(
                self.review_deadline, time.monotonic() + TERMINAL_REVIEW_SECONDS
            )

    def review_continues(self) -> bool:
        """Say whether the review still keeps this order from being closed.

        Returns:
            True inside the interval, and for Futures until a venue read has
            settled the final fill, or the fixed end of the review has passed and
            the last venue read didn't fail.
        """
        return self.cancel_proven_filled is None and (
            self.awaiting_terminal_review()
            or (
                self.review_unanswered
                and self.review_deadline is not None
                and (self.review_unread or time.monotonic() < self.review_deadline)
            )
        )

    def forget_inferred_fill(self) -> None:
        """Start over when the venue shows the order as open again.

        A fill inferred before that can't confirm one inferred later. The review
        then waits for a new answer and one more interval, even if its end has
        already passed. Booked and reported quantities stay.
        """
        self.inferred_fill = None
        if self.review_deadline is not None:
            self.review_unanswered = True
            self.review_unread = True

    def repeats_inferred_fill(self, filled: float) -> bool:
        """Compare an inferred final fill with the previous venue read.

        The venue may show the last fill late. A quantity counts as repeated
        only if two reads that are one review interval apart agree. Every other
        quantity starts a new interval, but never moves the end of the review.

        Args:
            filled: Final fill of this read, exactly as the venue's fills add up.

        Returns:
            Whether an earlier read showed the same quantity.
        """
        now = time.monotonic()
        if self.inferred_fill is not None and math.isclose(self.inferred_fill, filled):
            return now - self.inferred_fill_since >= TERMINAL_REVIEW_SECONDS
        self.inferred_fill = filled
        self.inferred_fill_since = now
        interval_end = now + TERMINAL_REVIEW_SECONDS
        self.terminal_review_at = (
            interval_end
            if self.review_deadline is None
            else min(interval_end, self.review_deadline)
        )
        return False


def _ledger_boundary_mark(
    boundary: SpotReplayBoundaryCapture | None,
) -> LedgerBoundaryMark | None:
    """Copy the reconciliation boundary used as the ledger backfill floor.

    Args:
        boundary: This cycle's capture, or ``None`` when capture failed.

    Returns:
        The ledger floor, or ``None`` when no capture exists.
    """
    if boundary is None:
        return None
    return LedgerBoundaryMark(
        as_of=boundary.as_of,
        source_watermark=boundary.source_watermark,
        session_id=boundary.session_id,
        sequence_id=boundary.sequence_id,
    )


def _position_evidence_fields(position: OpenPositionSnapshot) -> dict[str, float | str]:
    """Return Kraken position evidence keys that the venue actually sent.

    Args:
        position: Parsed open-position snapshot.

    Returns:
        Evidence fields present on the snapshot. Absent fields stay omitted.
    """
    fields: dict[str, float | str] = {}
    if position.vol_closed is not None:
        fields["vol_closed"] = position.vol_closed
    if position.fee is not None:
        fields["fee"] = position.fee
    if position.rollovertm is not None:
        fields["rollovertm"] = position.rollovertm
    return fields


def _use_exact_fill_delta(
    execution: ExecutionUpdate, previous: float, exchange: OrderExchange, oneshot: bool | None
) -> bool:
    """Preserve cash-journal arithmetic and prove an ordinary Kraken fill before opting in.

    The Spot stream supplies the last quantity as decimal text but its cumulative
    is normally a float. Compare the reported quantity with the full movement
    from this specific watermark before converting the difference back to a
    float. Even a one-quantum gap belongs to more than this fill.

    Args:
        execution: Venue frame carrying the incremental quantity.
        previous: Published or durable cumulative, according to the caller.
        exchange: Venue of the tracked order.
        oneshot: Whether a cash journal owns this order, or None while unknown.

    Returns:
        Whether decimal subtraction applies to this watermark.
    """
    if oneshot is not False:
        return True
    quantity_text = getattr(execution, "last_qty_decimal", None)
    if (
        exchange != ExchangeEnum.KRAKEN
        or not isinstance(quantity_text, str)
        or not is_positive_finite(execution.last_qty)
        or not is_positive_finite(execution.cum_qty)
    ):
        return False
    cumulative_text = getattr(execution, "cum_qty_decimal", None)
    try:
        quantity = Decimal(quantity_text)
        cumulative = Decimal(str(execution.cum_qty))
        return (
            quantity.is_finite()
            and float(quantity) == execution.last_qty
            and (cumulative_text is None or Decimal(cumulative_text) == cumulative)
            and cumulative - Decimal(str(previous)) == quantity
        )
    except InvalidOperation:
        return False


def _fill_delta(cumulative: float, previous: float, exact: bool) -> float:
    """Subtract exact quantities before converting to storage floats when warranted."""
    if exact:
        return float(Decimal(str(cumulative)) - Decimal(str(previous)))
    return cumulative - previous


def _is_inferred_end(snapshot: ExchangeOrderSnapshot) -> bool:
    """Return whether the client only concluded this end from the order's fills."""
    return getattr(snapshot, "final_fill_inferred", False) is True


def _proven_cancelled_fill(snapshot: ExchangeOrderSnapshot) -> float | None:
    """Return the final fill of a cancelled order when the venue accounted for all of it.

    Some cancel replies carry no quantities and arrive as zeros, and venue
    converters normalize an absent, blank, or invalid execution quantity to
    zero while setting ``filled_reported=False``. Only a snapshot whose
    venue-reported, finite, non-negative filled and remaining sizes add up to a
    positive order amount proves that no further fill report is outstanding.
    An end inferred from the fills alone proves nothing by itself.
    """
    if not getattr(snapshot, "filled_reported", True) or _is_inferred_end(snapshot):
        return None
    amount = snapshot.amount
    filled = snapshot.filled
    if not math.isfinite(amount) or not math.isfinite(filled) or amount <= 0.0 or filled < 0.0:
        return None
    remaining = snapshot.remaining
    if not math.isfinite(remaining) or remaining < 0.0:
        return None
    if math.isclose(filled + remaining, amount):
        return filled
    return None


def _fee_breakdown_payload(execution: ExecutionUpdate, *booked_sizes: float) -> str:
    """Preserve the venue's per-asset fee list without collapsing it.

    Args:
        execution: Execution update from the venue.
        booked_sizes: Quantity of the durable fill row and of the published fill.

    Returns:
        A JSON list of asset and exact quantity. An empty list means the
        venue charged no fee. The scalar fee on the execution row is unchanged.
        One more entry marks a corrective fill and one that isn't exactly this
        execution. The venue time doesn't date their whole quantity, so the entry
        holds the current time, by which all of it was executed.
    """
    rows: list[dict[str, str]] = []
    for item in execution.fees or []:
        quantity = item.quantity_decimal
        if not quantity:
            quantity = format(Decimal(str(item.quantity)), "f")
        rows.append({"asset": item.asset, "quantity": quantity})
    corrective = (execution.exec_id or "").startswith(CORRECTIVE_EXEC_ID_PREFIX)
    if (
        corrective
        or execution.last_qty is None
        or not all(
            math.isclose(size, execution.last_qty, rel_tol=1e-6, abs_tol=1e-12)
            for size in booked_sizes
        )
    ):
        rows.append({EXECUTED_BY_KEY: datetime.now(UTC).isoformat()})
    return json.dumps(rows, sort_keys=True)


class ExchangeExecutorService[T: ExchangeClientBase](RegisterableProcess, ABC):
    """Base service for executing orders on exchanges via ZMQ messaging.

    Attributes:
        PRIVATE_TERMINAL_STREAM: Whether terminal frames on the execution path
            come from a private venue stream. A polling venue derives them
            from the same REST reads that confirm a cancel, so they cannot
            replace the review interval.
        LATE_ACCEPTANCE_S: How long after a submit without an answer the venue
            may still accept the order. Its not knowing the order proves
            nothing before that. Zero means that it proves it at once.
        CANCEL_REFUSAL_IS_PROVEN: Whether a cancel that fails with an ordinary
            error provably canceled nothing. Otherwise only the order's state
            can tell.
        UNFINISHED_START_RISK: What a report about an unfinished start adds,
            because this executor does more than carry out commands.
    """

    PRIVATE_TERMINAL_STREAM: ClassVar[bool] = True
    LATE_ACCEPTANCE_S: ClassVar[float] = 0.0
    CANCEL_REFUSAL_IS_PROVEN: ClassVar[bool] = False
    UNFINISHED_START_RISK: ClassVar[str] = ""

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Return default parameters for the executor service.

        Args:
            settings: Application settings instance.

        Returns:
            Dictionary of default parameters for this executor.
        """
        return {"wallet_public_id": ""}

    def __init__(self, wallet_public_id: str = "") -> None:
        """Initialize the instance.

        Args:
            wallet_public_id: Multi-tenant routing key. When
                non-empty, the executor loads credentials from
                ``wallet_credentials`` via ``CredentialResolver`` at
                startup and drops incoming command messages whose
                ``wallet_public_id`` does not match. When empty (the
                legacy default preserved for tests that instantiate
                concrete executors directly), ``_resolve_credentials``
                is a no-op and ``self._credentials`` stays ``None``;
                those tests must inject ``self._credentials`` directly
                before calling ``start()``, otherwise the concrete
                ``_create_exchange_client`` raises ``RuntimeError``.
        """
        self.settings = get_settings()
        self.wallet_public_id: str = wallet_public_id
        self._credentials: dict[str, str] | None = None
        self._credential_version: CredentialVersion | None = None
        self._execution_route: CapturedExecutionRoute | None = None
        self.context: zmq.asyncio.Context | None = None
        self.subscriber: ValidatedSubscriber | None = None
        self.publisher: ValidatedPublisher | None = None
        self.msg_publisher: MessagePublisher | None = None
        self._tracker: SequenceTracker = SequenceTracker()
        self._gap_detector: GapDetector = GapDetector()
        self.running = False
        self.heartbeat_seq = 0
        self.exchange_client: T | None = None
        self._client_context_active: bool = False
        self.repository: Repository | None = None
        self._settings_service: SettingsService | None = None
        self.pending_orders: dict[str, PendingOrderState] = {}
        self._native_inventory_parked: dict[str, FuturesInventoryRecoveryObservation] = {}
        self._native_restore_ids: set[str] | None = set()
        self.client_by_exchange: dict[str, str] = {}
        self.orphaned_executions: dict[str, list[tuple[ExecutionUpdate, float]]] = {}
        self.orphan_ttl_seconds: float = 5.0
        self.orphan_max_frames_per_order: int = _ORPHAN_MAX_FRAMES_PER_ORDER
        self.orphan_drop_count: int = 0
        self._initialize_terminal_retry_state()
        self._seen_exec_ids: OrderedDict[str, None] = OrderedDict()
        self._exec_stream_restarts: int = 0
        self._task_restarts: dict[str, int] = {}
        self._task_last_pass: dict[str, float] = {}
        self._task_last_death: dict[str, float] = {}
        self._task_streak_started: dict[str, float] = {}
        self._task_deaths_in_streak: dict[str, int] = {}
        self._venue_recon_failure_count = 0
        self._venue_recon_success_streak = 0
        self._last_venue_recon_error = ""
        self._account_observer_failure_count = 0
        self._order_inflight_started: float | None = None
        self._ambiguous_rotation_offset: int = 0
        self._dispatched_rotation_offset: int = 0
        self._dispatched_absence_counts: dict[str, int] = {}
        self._dispatched_unknown_published: set[str] = set()
        self._ghost_foreign_warned: OrderedDict[str, None] = OrderedDict()
        self._pending_rejected_restores: dict[str, TradeCommandRow] = {}
        self._gap_fee_deferrals: dict[str, int] = {}
        self._verify_unsupported_logged: bool = False
        self._recon_lock = asyncio.Lock()
        self._background_tasks: set[asyncio.Task[None]] = set()
        self._initialize_account_reconciliation_state()

    def _initialize_terminal_retry_state(self) -> None:
        """Initialize the terminal evidence retry map and episode diagnostics.

        Startup recovery retries a failed spot row by public id until its row
        is no longer active. A row that cannot be rebuilt without invented data
        is kept for operator review instead. A recently retired live holder can
        resume tracking when a stronger REST confirmation arrives after cleanup.
        """
        self._spot_restore_ids: set[str] | None = set()
        self._unresolved_fill_frames: dict[str, list[ExecutionUpdate]] = {}
        self._unhealed_accept_events: dict[str, RecordVenueEventParams] = {}
        self._terminal_recovery_review: dict[str, str] = {}
        self._retired_pending: OrderedDict[str, PendingOrderState] = OrderedDict()
        self._in_flight_cancel_cids: dict[str, int] = {}
        self._unrecorded_order_terminals: dict[str, RecordVenueEventParams] = {}
        self.unrecorded_order_terminal_drop_count: int = 0
        self._unrecorded_order_terminal_dropped_cids: set[str] = set()
        self.requested_cancel_terminal_held_count: int = 0
        self._requested_cancel_terminal_held_cids: set[str] = set()

    def _initialize_account_reconciliation_state(self) -> None:
        """Initialize the start, waiting commands and the tasks that watch the account."""
        self._patient_start = PatientStart()
        self._spot_account_reread = SpotAccountReread()
        self._order_generation = 0
        self._waiting_commands = WaitingCommands()
        self._portfolio_reconciliation_tasks: dict[
            _PortfolioReconciliationKey, asyncio.Task[None]
        ] = {}
        self._account_observer_tasks: set[asyncio.Task[None]] = set()
        self._live_halt_retry_tasks: set[asyncio.Task[None]] = set()
        self._portfolio_drift_notification_tasks: set[asyncio.Task[None]] = set()
        self._unmatched_fills: dict[str, list[ExecutionUpdate]] = {}
        self._unmatched_fill_read_lock = asyncio.Lock()
        self._pending_kraken_order_ids: dict[str, str] = {}
        self._unsent_closure_failing_since: dict[str, float] = {}
        self._account_state_invalidation_tasks: set[asyncio.Task[None]] = set()
        self._spot_precision_evidence_tasks: set[asyncio.Task[None]] = set()
        self._spot_precision_evidence_active_tasks: dict[str, asyncio.Task[None]] = {}
        self._spot_precision_evidence_in_flight: dict[str, _SpotPrecisionEvidenceWork] = {}
        self._spot_precision_evidence_pending_latest: dict[str, _SpotPrecisionEvidenceWork] = {}
        self._portfolio_reconciliation_dispatch_open = False
        self._portfolio_reconciliation_failure_count = 0
        self._last_portfolio_reconciliation_error = ""

    def _require_context(self) -> zmq.asyncio.Context:
        """Return initialized ZMQ context or raise an explicit runtime error.

        Returns:
            Initialized ZMQ context.

        Raises:
            RuntimeError: If socket setup has not initialized the context.
        """
        context = self.context
        if context is None:
            raise RuntimeError("ZMQ context must exist before subscriber setup")
        return context

    def _require_exchange_client(self) -> T:
        """Return initialized exchange client or raise an explicit runtime error.

        Returns:
            Initialized exchange client.

        Raises:
            RuntimeError: If exchange-client setup has not completed.
        """
        exchange_client = self.exchange_client
        if exchange_client is None:
            raise RuntimeError(_EXCHANGE_NOT_INIT_MSG)
        return exchange_client

    def _require_repository(self) -> Repository:
        """Return initialized repository or raise an explicit runtime error.

        Returns:
            Initialized repository.

        Raises:
            RuntimeError: If repository setup has not completed.
        """
        repository = self.repository
        if repository is None:
            raise RuntimeError("Repository not initialized")
        return repository

    def _require_sqlalchemy_repository(self) -> SQLAlchemyRepository:
        """Return initialized SQLAlchemy repository or raise explicit type error.

        Returns:
            Initialized SQLAlchemy repository.

        Raises:
            RuntimeError: If repository setup has not completed.
            TypeError: If the configured repository is not SQLAlchemy-backed.
        """
        repository = self._require_repository()
        if not isinstance(repository, SQLAlchemyRepository):
            raise TypeError("SQLAlchemyRepository required")
        return repository

    def _install_execution_observation_capture(self) -> None:
        """Attach source persistence to the actual client before any private subscription."""
        client = self._require_exchange_client()
        if not isinstance(client, ExchangeClientBase):
            return
        client.bind_execution_identity(self.wallet_public_id, self._credential_version)
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return
        client.set_execution_observation_sink(
            DurableExecutionObservationSink(
                repository,
                client.execution_client_selection,
                self._current_execution_route,
                self._tracker,
            )
        )

    def _current_execution_route(self) -> CapturedExecutionRoute | None:
        """Return this executor's latest actual account-response authority, if available.

        Returns:
            Historical source authority; new admission must separately check freshness.
        """
        return self._execution_route

    @abstractmethod
    def _create_exchange_client(self) -> T:
        """Create and return the exchange client instance.

        Returns:
            Exchange client instance for this executor.
        """
        ...

    @abstractmethod
    def _get_exchange_name(self) -> OrderExchange:
        """Return the trading exchange identifier.

        Returns:
            Trading exchange enum value for this executor.
        """
        ...

    async def _initialize_settings(self) -> None:
        """Initialize settings service with database access."""
        self.repository = get_repository(self.settings.db_url)
        settings_service = await get_settings_service(
            self.settings.db_url,
            self.settings.zmq_broker_xsub,
        )
        self.settings = get_settings_with_service(settings_service)
        self._settings_service = settings_service
        logger.info("AppSettings service initialized with database access")

    async def _resolve_credentials(self, exchange_name: OrderExchange) -> None:
        """Load wallet-scoped credentials when wallet_public_id is populated.

        Per-wallet executor instances resolve their credentials from
        ``wallet_credentials`` via ``CredentialResolver`` exactly once
        during startup. When ``self.wallet_public_id`` is empty
        (legacy template path used by tests that instantiate concrete
        executors directly), no lookup happens and ``self._credentials``
        stays ``None``; those tests must inject ``self._credentials``
        directly before ``start()`` or the concrete
        ``_create_exchange_client`` will raise ``RuntimeError``.

        Args:
            exchange_name: Exchange identifier used as the credential
                lookup key (normalized to lowercase by the resolver).

        Raises:
            RuntimeError: When ``self.wallet_public_id`` is set but the
                repository has not yet been initialized.
            CredentialNotFoundError: When no active credential row
                exists for the wallet/exchange pair. Propagated so the
                executor process fails fast at startup.
        """
        self._credential_version = None
        if not self.wallet_public_id:
            return
        if self.repository is None:
            raise RuntimeError(
                "ExchangeExecutorService._resolve_credentials requires "
                "repository initialization before credential lookup."
            )
        resolver = CredentialResolver(self.repository)
        self._credentials = await resolver.get_credentials(
            exchange=exchange_name,
            wallet_public_id=self.wallet_public_id,
        )
        self._credential_version = resolver.selected_version
        await self._publish_loaded_credential()
        logger.info(
            f"ExchangeExecutorService[{exchange_name}]: Resolved credentials "
            f"for wallet={self.wallet_public_id}"
        )

    def loaded_credential_revision(self) -> CredentialVersion | None:
        """Return the credential revision loaded at startup.

        Returns:
            The loaded revision, or None when startup did not select a real
            credential version. A missing value is not replaced with the
            latest database row.
        """
        version = self._credential_version
        if isinstance(version, CredentialVersion):
            return version
        return None

    async def _publish_loaded_credential(self) -> None:
        """Persist the revision this process loaded so admission can pin it."""
        version = self.loaded_credential_revision()
        if version is None or not isinstance(self.repository, SQLAlchemyRepository):
            return
        with database_outage_boundary():
            await write_loaded_credential_witness(
                self.repository,
                version.wallet_public_id,
                version.exchange,
                version.public_id,
                version.timestamp,
            )

    def _is_for_my_wallet(self, msg: Any) -> bool:
        """Filter guard: is this command targeted at my wallet instance?

        Per-wallet executor instances all subscribe to the same
        exchange-prefix topic. Each instance drops commands whose
        ``wallet_public_id`` does not match its own. When
        ``self.wallet_public_id`` is empty (legacy template path),
        every message is accepted — this branch only fires for
        single-wallet template instances and tests that instantiate
        executors directly without populating a wallet.

        Args:
            msg: Parsed command message (OrderRequestData,
                OrderCancelData, or OrderReplaceData). The filter
                reads the optional ``wallet_public_id`` attribute.

        Returns:
            True if the message should be processed by this executor
            instance, False if it must be silently dropped.
        """
        if not self.wallet_public_id:
            return True
        msg_wallet = getattr(msg, "wallet_public_id", "") or ""
        return msg_wallet == self.wallet_public_id

    def _connect_order_subscriber(self, exchange_name: OrderExchange) -> None:
        """Build, connect, and subscribe the order-commands SUB socket.

        Extracted from :meth:`_setup_zmq_sockets` so the order-handler
        supervisor can rebuild ONLY its own subscriber before a respawn —
        the dominant order-handler fault is a poisoned or closed SUB
        socket, and re-entering the loop on the same dead socket would
        just die again.

        Args:
            exchange_name: Exchange name for topic prefix construction.
        """
        context = self._require_context()
        raw_sub_socket = context.socket(zmq.SUB)
        apply_hwm(raw_sub_socket, rcvhwm=HWM_ORDER_FLOW)
        raw_sub_socket.connect(self.settings.zmq_broker_xpub)
        self.subscriber = ValidatedSubscriber(raw_sub_socket)
        cmd_prefix = order_commands_prefix(exchange_name)
        self.subscriber.subscribe(cmd_prefix)
        self.subscriber.subscribe("system.symbol_aliases")
        self.subscriber.subscribe("system.settings")
        logger.info(
            f"ExchangeExecutorService[{exchange_name}]: Subscribed to {cmd_prefix}, "
            f"system.symbol_aliases, system.settings from {self.settings.zmq_broker_xpub}"
        )

    def _rebuild_order_subscriber(self) -> None:
        """Replace the order-commands subscriber with a fresh socket.

        Runs as the order-handler supervisor's pre-respawn hook: closes
        the old SUB (LINGER 0 — never block a respawn on unsent acks) and
        connects a new one with identical subscriptions. Local-safe: the
        subscriber is consumed only by the order handler.
        """
        old = self.subscriber
        if old is not None:
            try:
                old.setsockopt(zmq.LINGER, 0)
                old.close()
            except Exception as exc:
                logger.warning(f"Closing poisoned order subscriber failed: {exc!r}")
        self._connect_order_subscriber(self._get_exchange_name())

    def _setup_zmq_sockets(self, exchange_name: OrderExchange) -> None:
        """Create and connect ZMQ subscriber and publisher sockets.

        Args:
            exchange_name: Exchange name for topic prefix construction.
        """
        self.context = zmq.asyncio.Context()
        self._connect_order_subscriber(exchange_name)
        raw_pub_socket = self.context.socket(zmq.PUB)
        apply_hwm(raw_pub_socket, sndhwm=HWM_ORDER_FLOW)
        raw_pub_socket.connect(self.settings.zmq_broker_xsub)
        self.publisher = ValidatedPublisher(raw_pub_socket)
        self.msg_publisher = MessagePublisher(self.publisher, self._tracker)
        logger.info(
            f"ExchangeExecutorService[{exchange_name}]: "
            f"Publishing to broker {self.settings.zmq_broker_xsub}"
        )

    async def _recover_pending_orders(self, exchange_name: OrderExchange) -> None:
        """Rebuild pending order state from exchange and database on startup.

        Runs before the order handler loop to ensure in-flight orders from
        a previous session are tracked. This prevents orphaned execution
        events from being dropped.

        Steps:
        1. Query exchange for open orders via get_orders(status=OPEN).
        2. Query DB for active orders via get_active_orders_for_recovery.
        3. Correlate: rebuild PendingOrderState for orders found on exchange.
        4. For DB-active orders missing on exchange: verify via get_order()
           and mark terminal if genuinely absent.

        Args:
            exchange_name: Exchange name for logging and DB queries.
        """
        exchange_client = self._require_exchange_client()
        if self.repository is None:
            logger.warning(f"[{exchange_name}] No repository, skipping recovery")
            return
        if isinstance(exchange_client, KrakenFuturesExchangeClient):
            await self._recover_native_inventory_orders(
                exchange_client, exchange_name, startup=True
            )
            return
        try:
            exchange_open = await exchange_client.get_orders(status=ExchangeOrderStatusEnum.OPEN)
        except Exception as e:
            logger.error(f"[{exchange_name}] Failed to query exchange open orders: {e}")
            exchange_open = []
        exchange_by_id: dict[str, Any] = {o.id: o for o in exchange_open}
        self._spot_restore_ids = None
        now = datetime.now(UTC)
        try:
            db_active = await self.repository.get_active_orders_for_recovery(
                exchange=exchange_name,
                as_of=now,
                wallet_public_id=self.wallet_public_id,
            )
        except Exception as e:
            logger.error(f"[{exchange_name}] Failed to query DB active orders: {e}")
            return
        recovered = 0
        failed: set[str] = set()
        for db_order in db_active:
            if await self._recover_or_schedule(
                db_order, exchange_by_id, exchange_name, repeated=False, failed=failed
            ):
                recovered += 1
        self._spot_restore_ids = failed
        logger.info(
            f"[{exchange_name}] Recovery complete: {recovered} pending orders restored "
            f"from {len(db_active)} DB active / {len(exchange_open)} exchange open"
        )

    async def _recover_or_schedule(
        self,
        db_order: OrderRow,
        exchange_by_id: dict[str, ExchangeOrderSnapshot],
        exchange_name: OrderExchange,
        *,
        repeated: bool,
        failed: set[str],
    ) -> bool:
        """Recover one spot row, or keep a failed untracked row for reconciliation.

        A rolled-back terminal restore leaves the row active without a route.
        The trader hold would then expire while the fill is still unbooked,
        so the next reconciliation cycle retries the row.

        Args:
            db_order: Active DB order row to restore.
            exchange_by_id: Current exchange open-order map.
            exchange_name: Executor exchange name.
            repeated: Whether this attempt is a reconciliation retry.
            failed: Accumulator set receiving public IDs that need another retry.

        Returns:
            Whether the order is tracked after this attempt.
        """
        try:
            return await self._recover_single_order(db_order, exchange_by_id, exchange_name)
        except Exception as exc:
            if (
                await self._restore_failed(db_order, exchange_name, exc, repeated=repeated)
                and db_order.get("client_order_id") not in self.pending_orders
            ):
                failed.add(db_order["public_id"])
            return False

    async def _retry_failed_spot_recoveries(self, exchange_name: OrderExchange) -> None:
        """Retry failed startup rows against the current active snapshot.

        ``None`` denotes a startup snapshot that could not be read yet and must
        be scanned in full. A row that is no longer active was settled elsewhere
        and leaves the retry set. A failed read or mid-loop cancellation keeps
        the previous retry set intact for the next cycle.

        Args:
            exchange_name: Executor exchange name.
        """
        if self.repository is None:
            return
        pending_ids = self._spot_restore_ids
        if pending_ids is not None and not pending_ids:
            return
        try:
            rows = await self.repository.get_active_orders_for_recovery(
                exchange=exchange_name,
                as_of=datetime.now(UTC),
                wallet_public_id=self.wallet_public_id,
            )
        except Exception as exc:
            logger.warning(
                "[{}] Recovery retry could not read active orders: {}", exchange_name, exc
            )
            return
        remaining: set[str] = set()
        repeated = pending_ids is not None
        for row in rows:
            if (pending_ids is None or row["public_id"] in pending_ids) and row[
                "client_order_id"
            ] not in self.pending_orders:
                await self._recover_or_schedule(
                    row, {}, exchange_name, repeated=repeated, failed=remaining
                )
        self._spot_restore_ids = remaining

    async def _restore_failed(
        self, order: OrderRow, exchange: OrderExchange, exc: Exception, *, repeated: bool
    ) -> bool:
        """Classify a failed restore, park permanent failures durably, and decide retry.

        A ``ValueError`` (deterministic corrupt row or unresolvable legacy id)
        or ``NotImplementedError`` (adapter cannot prove the order by client id)
        cannot heal by retrying the same lookup. It is logged once at CRITICAL,
        recorded in the in-memory review map for heartbeat reporting, and parked
        durably via :meth:`_park_for_recovery_review` so new exposure stays
        blocked across restarts. If the durable guard write itself fails, the
        order remains in the retry set until the review park commits. Other
        errors are treated as transient and retried.

        Args:
            order: Active DB order row whose recovery failed.
            exchange: Executor exchange name.
            exc: Raised exception.
            repeated: Whether this was a retry cycle.

        Returns:
            Whether a later cycle should retry this order.
        """
        identity = order["public_id"]
        client_id = order.get("client_order_id") or ""
        if isinstance(exc, (ValueError, NotImplementedError)):
            if identity not in self._terminal_recovery_review:
                self._terminal_recovery_review[identity] = client_id
                logger.critical(
                    "[{}] Recovery for order {} needs operator review and is not retried: {}. "
                    "Reconcile its fills and position manually.",
                    exchange,
                    client_id,
                    exc,
                )
            parked = await self._park_for_recovery_review(order, f"recovery needs review: {exc}")
            if not parked:
                logger.warning(
                    "[{}] Durable recovery review park failed for order {}; keeping in retry set",
                    exchange,
                    client_id,
                )
                return True
            return False
        if repeated:
            logger.warning("[{}] Recovery retry for order {} failed: {}", exchange, client_id, exc)
        else:
            logger.opt(exception=exc).error(
                "[{}] Recovery failed for order {}, retrying on reconciliation",
                exchange,
                client_id,
            )
        return True

    async def _current_native_inventory(
        self, client: KrakenFuturesExchangeClient, purpose: InventoryReadPurpose
    ) -> CurrentFuturesInventoryRead:
        """Read qualified inventory without making missing prerequisites a successful empty book."""
        if not isinstance(self.repository, SQLAlchemyRepository):
            return CurrentFuturesInventoryRead(None, None, "inventory_repository_unavailable")
        try:
            return await refresh_current_futures_inventory(
                self.repository, client, purpose, self._tracker
            )
        except Exception:
            return CurrentFuturesInventoryRead(None, None, "inventory_read_unavailable")

    async def _recover_native_inventory_orders(
        self,
        client: KrakenFuturesExchangeClient,
        exchange_name: OrderExchange,
        *,
        startup: bool = False,
    ) -> bool:
        """Restore confirmed terminals at startup and retry failed reads against fresh active rows.

        A qualified complete inventory proves only an observation of presence or
        absence. It cannot reconstruct the original command admission, authorize
        adoption or prove an absent order terminal. Only a scoped durable
        terminal can restart fill recovery independently of inventory.

        Returns:
            Whether the venue inventory was available.
        """
        if startup:
            self._native_restore_ids = None
        tracked = set(self.pending_orders)
        current = await self._current_native_inventory(client, "kraken_futures.open_orders")
        self._forget_fills_of_open_orders(current)
        if self.repository is None:
            return current.available
        try:
            rows = await self.repository.get_active_orders_for_recovery(
                exchange=exchange_name,
                as_of=datetime.now(UTC),
                wallet_public_id=self.wallet_public_id,
            )
        except Exception:
            self._native_inventory_parked = {
                identity: replace(
                    observation, presence="unavailable", reason="durable_orders_unavailable"
                )
                for identity, observation in self._native_inventory_parked.items()
            }
            logger.warning(f"[{exchange_name}] Native recovery durable orders unavailable")
            return current.available
        tracked.update(self.pending_orders)
        rows = [row for row in rows if row["client_order_id"] not in tracked]
        rows = await self._restore_native_terminals(rows, exchange_name)
        inventory = (
            current.snapshot if isinstance(current.snapshot, FuturesOpenOrdersSnapshot) else None
        )
        reason = "inventory_orders_snapshot_unavailable" if current.available else current.reason
        self._native_inventory_parked = {
            row["public_id"]: observe_futures_recovery_order(row, inventory, reason) for row in rows
        }
        for row in rows:
            await self._park_for_recovery_review(row, "native submission context unavailable")
        if rows:
            logger.warning(
                f"[{exchange_name}] Native recovery parked {len(rows)} durable orders: "
                f"original submission context unavailable; inventory={current.reason}"
            )
        return current.available

    def _forget_fills_of_open_orders(self, current: CurrentFuturesInventoryRead) -> None:
        """Start the inference over for every tracked order that the inventory lists as open."""
        if not isinstance(current.snapshot, FuturesOpenOrdersSnapshot):
            return
        for listed in current.snapshot.orders:
            client_id = self.client_by_exchange.get(listed.venue_order_id)
            if client_id is not None and (pending := self.pending_orders.get(client_id)):
                pending.forget_inferred_fill()

    async def _restore_native_terminals(
        self, orders: list[OrderRow], exchange: OrderExchange
    ) -> list[OrderRow]:
        """Retry only failed startup identities still present in the active snapshot.

        None denotes a startup snapshot that has never been read successfully.
        A successful scan replaces the retry set, dropping vanished identities.
        A deterministic failure stays parked for operator review.
        """
        parked: list[OrderRow] = []
        failed: set[str] = set()
        repeated = self._native_restore_ids is not None
        for order in orders:
            identity = order["public_id"]
            if self._native_restore_ids is not None and identity not in self._native_restore_ids:
                parked.append(order)
                continue
            try:
                if await self._restore_confirmed_terminal(order, exchange):
                    continue
            except Exception as exc:
                if await self._restore_failed(order, exchange, exc, repeated=repeated):
                    failed.add(identity)
            parked.append(order)
        self._native_restore_ids = failed
        return parked

    @staticmethod
    def _validated_terminal_restore_fields(
        terminal: VenueEventRow, snapshot: ExchangeOrderSnapshot | None
    ) -> tuple[bool, float | None]:
        """Validate durable terminal status and cumulative fill before restoring.

        An unrecorded quantity stays unknown unless the venue reports a fill,
        so a restart never turns it into a proven zero.

        Args:
            terminal: Highest scoped ``order_terminal`` / ``order_terminal_quantity`` row.
            snapshot: Optional venue order snapshot.

        Returns:
            Tuple of ``(is_expired, cum_qty)``.

        Raises:
            ValueError: If status is not canceled/expired or ``cum_fill_size`` is
                non-finite or negative.
        """
        status_lower = str(terminal.get("status") or "").lower()
        if status_lower not in ("canceled", "cancelled", "expired"):
            raise ValueError(f"invalid durable terminal status: {terminal.get('status')!r}")
        raw_cum = terminal.get("cum_fill_size")
        if raw_cum is not None and (
            not isinstance(raw_cum, int | float) or not math.isfinite(raw_cum) or raw_cum < 0.0
        ):
            raise ValueError(f"invalid durable terminal cum_fill_size: {raw_cum!r}")
        snap_filled = (
            float(snapshot.filled)
            if snapshot is not None and is_positive_finite(snapshot.filled)
            else 0.0
        )
        if raw_cum is None:
            return status_lower == "expired", snap_filled or None
        return status_lower == "expired", max(float(raw_cum), snap_filled)

    def _snapshot_of_final_fill(
        self, terminal: VenueEventRow, snapshot: ExchangeOrderSnapshot | None
    ) -> ExchangeOrderSnapshot | None:
        """Drop a Futures read that can't settle a final quantity that nobody recorded.

        Args:
            terminal: Recorded end of the order.
            snapshot: Venue read at the restore.

        Returns:
            The read, or None if it shows the order as open, only infers its end,
            or doesn't account for the whole order.
        """
        if (
            snapshot is None
            or terminal["cum_fill_size"] is not None
            or not isinstance(self.exchange_client, KrakenFuturesExchangeClient)
        ):
            return snapshot
        ended = snapshot.status in (
            ExchangeOrderStatusEnum.CLOSED,
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.EXPIRED,
        )
        return snapshot if ended and _proven_cancelled_fill(snapshot) is not None else None

    async def _restore_confirmed_terminal(self, order: OrderRow, exchange: OrderExchange) -> bool:
        """Restore a confirmed cancel or expiry even if venue reads regress or fail.

        Only the exact wallet and live shard can authorize this path. Replay
        the published and durable fill watermarks before processing the
        terminal so fills publish in order before terminal projection. An
        inventory observation alone never creates an order.

        Args:
            order: Active DB order row.
            exchange: Executor exchange name.

        Returns:
            True when durable terminal evidence was present and handled.
        """
        venue_id = order.get("exchange_order_id")
        client_id = order["client_order_id"]
        if (
            not _is_usable_venue_order_id(venue_id)
            or exchange == ExchangeEnum.PAPER
            or not isinstance(self.repository, SQLAlchemyRepository)
        ):
            return False
        wallet = order.get("wallet_public_id") or self.wallet_public_id
        shard = compute_shard_key(
            exchange=exchange,
            instrument=order["instrument"],
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=wallet,
            strategy_tag=None,
        )
        events = await self.repository.get_order_lifecycle_events([client_id])
        terminal = highest_terminal(scoped_order_events(order, events, shard, wallet))
        terminal, reported = await self._read_reported_end(order, terminal, shard, wallet)
        if terminal is None:
            return False
        snapshot, _ = await self._resolve_recovery_snapshot(venue_id, order, {}, exchange)
        seeds = await self._read_recovery_watermarks(
            client_id,
            order["public_id"],
            OrderIdentityScope(
                exchange=exchange,
                instrument=order["instrument"],
                mode=order.get("mode") or ExecutionModeEnum.LIVE,
                wallet_public_id=wallet,
                exchange_order_id=venue_id,
                instrument_public_id=order.get("instrument_public_id"),
                order_public_id=order["public_id"],
            ),
            order.get("filled_size"),
        )
        if client_id in self.pending_orders:
            return True
        if seeds is None:
            raise RuntimeError("Cannot restore confirmed terminal without durable fill history")
        order, wire_type = _terminal_recovery_types(order)
        side = OrderSideEnum(order["side"])
        expired, cum_qty = self._validated_terminal_restore_fields(
            terminal, self._snapshot_of_final_fill(terminal, snapshot)
        )
        update = _SyntheticTerminal(
            order_id=venue_id,
            exec_type="expired" if expired else "canceled",
            order_status=(
                ExchangeOrderStatusEnum.EXPIRED if expired else ExchangeOrderStatusEnum.CANCELED
            ),
            symbol=order["instrument"],
            side=side,
            order_type=wire_type,
            timestamp=datetime.now(UTC),
            cum_qty=cum_qty,
        )
        pending, fills = self._register_recovered_pending(
            order, venue_id, snapshot, seeds, exchange
        )
        replayed = {
            row["exec_id"]
            for row in fills
            if row["exec_id"] and row["exec_id"] not in self._seen_exec_ids
        }
        async with pending.fill_lock:
            try:
                await self._republish_recovery_fill_rows(
                    fills, venue_id, pending, exchange, lock_held=True
                )
                if self.pending_orders.get(client_id) is pending:
                    if cum_qty is None:
                        await self._resume_native_review(pending, terminal, snapshot, reported)
                    if cum_qty is None and await self._review_unproven_cancel(pending, exchange):
                        pending.remember_terminal(update, private_stream=False)
                    else:
                        await self._handle_cancellation(update, venue_id, client_id, exchange)
            except BaseException:
                if self.pending_orders.get(client_id) is pending:
                    self._roll_back_restore(pending, venue_id, replayed)
                raise
        await self._flush_orphaned_inline(venue_id)
        return True

    async def _resume_native_review(
        self,
        pending: PendingOrderState,
        terminal: VenueEventRow,
        snapshot: ExchangeOrderSnapshot | None,
        reported: float,
    ) -> None:
        """Go on with the review of a restored Futures order that has no final quantity.

        Args:
            pending: Restored order whose ``fill_lock`` the caller holds.
            terminal: Recorded end of the order. The review counts from there.
            snapshot: Venue read at the restore. Its fill counts as reported.
            reported: Highest unbooked quantity that was stored before the restart.
        """
        if not isinstance(self.exchange_client, KrakenFuturesExchangeClient):
            return
        recorded_for = datetime.now(UTC) - terminal["timestamp"]
        pending.start_native_review(recorded_for.total_seconds())
        pending.kept_reported_fill = reported
        if snapshot is not None and is_positive_finite(snapshot.filled):
            reported = max(reported, snapshot.filled)
        self._update_cancel_fill_floor(pending, reported_filled=reported, proven_filled=None)
        await self._keep_reported_fill(
            pending, cast(str, pending.exchange_order_id), ExchangeEnum.KRAKEN_FUTURES
        )

    async def _read_reported_end(
        self, order: OrderRow, terminal: VenueEventRow | None, shard: str, wallet: str
    ) -> tuple[VenueEventRow | None, float]:
        """Read what a Futures order was held for before a restart.

        A report is stored only once the end of the order is confirmed. If that
        end was withheld until the fill is booked, the report stands in for it,
        without a quantity.

        Args:
            order: Active order row under recovery.
            terminal: Recorded end of the order. Its final quantity outranks any report.
            shard: Full shard key of the order.
            wallet: Full wallet identity.

        Returns:
            The end of the order, if known, and its highest stored report or zero.
        """
        if (terminal is not None and terminal["cum_fill_size"] is not None) or not isinstance(
            self.exchange_client, KrakenFuturesExchangeClient
        ):
            return terminal, 0.0
        repository = cast(SQLAlchemyRepository, self.repository)
        events = await repository.get_reported_fill_events(order["client_order_id"])
        reports = [
            event
            for event in scoped_order_events(order, events, shard, wallet)
            if is_positive_finite(event["cum_fill_size"])
        ]
        if not reports:
            return terminal, 0.0
        first = reports[0].copy()
        first["cum_fill_size"] = None
        return terminal or first, max(event["cum_fill_size"] or 0.0 for event in reports)

    async def _keep_reported_fill(
        self, pending: PendingOrderState, exchange_oid: str, exchange_name: OrderExchange
    ) -> None:
        """Store a reported fill that isn't booked yet, so that a restart still knows it.

        The row is provisional. It says that the order ended, but neither that
        the quantity is final nor that it is booked. A failed write is tried
        again in the next cycle.

        Args:
            pending: Tracked order whose ``fill_lock`` the caller holds.
            exchange_oid: Venue-assigned order id.
            exchange_name: Executor exchange.
        """
        reported = pending.cancel_unproven_filled
        if (
            not isinstance(self.exchange_client, KrakenFuturesExchangeClient)
            or reported <= pending.kept_reported_fill
            or covers_fill_quantity(pending.last_seen_cum_qty, reported)
        ):
            return
        client_id = pending.request.client_order_id
        ended = pending.stream_terminal_pending
        try:
            instrument, strategy_tag = await self._order_terminal_metadata(
                client_id, pending, exchange_name, pending.request.instrument
            )
            await self._record_venue_event(
                {
                    "event_type": ORDER_FILL_REPORTED,
                    "exchange_name": exchange_name,
                    "instrument": instrument,
                    "strategy_tag": strategy_tag,
                    "exchange_order_id": exchange_oid,
                    "client_order_id": client_id,
                    "status": ended.exec_type if ended is not None else "canceled",
                    "cum_fill_size": reported,
                }
            )
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] The reported fill of {client_id} is not stored yet: {exc}"
            )
            return
        pending.kept_reported_fill = reported

    def _roll_back_restore(
        self, pending: PendingOrderState, venue_id: str, replayed: set[str]
    ) -> None:
        """Return a failed restore to the state its retry starts from.

        Both routes go, and so do exec ids this attempt marked as seen. A
        retry republishes those rows under their original ids, which every
        consumer dedupes. A stale seen id would drop that replay without
        advancing the cumulative, so a later corrective could book the same
        quantity again under a synthetic id. Durable terminal evidence and
        a published terminal stay: the retry reads and repeats them.
        """
        pending.recovery_failed = True
        self.pending_orders.pop(pending.request.client_order_id, None)
        self.client_by_exchange.pop(venue_id, None)
        for exec_id in replayed:
            self._seen_exec_ids.pop(exec_id, None)

    async def _recover_single_order(
        self,
        db_order: OrderRow,
        exchange_by_id: dict[str, ExchangeOrderSnapshot],
        exchange_name: OrderExchange,
    ) -> bool:
        """Recover one DB-active order: honest seeds, healing, tracking.

        Replaces the silent re-baseline that seeded both watermarks from
        the venue's CURRENT cumulative — which made every downtime fill
        invisible forever (the next recon cycle computed
        ``gap = filled - last_seen = 0`` by construction). Sequence:

        1. Read the durable plane (``venue_events`` cumulative fill rows)
           and the published plane (``executions`` rows — inserted
           only after a successful publish) and seed the dual watermarks
           from what each plane actually proves.
        2. Resolve the venue snapshot and classify open / terminal /
           unverifiable. Unverifiable orders are PARKED with DB seeds and
           no emission — the recon loop retries them every cycle instead
           of the order silently vanishing from tracking.
        3. Register the pending entry FIRST (real ``db_order_id`` PK, so
           post-recovery status updates hit the actual row) and pre-warm
           the exec-id LRU with already-published row ids.
        4. Republish recorded-but-unproven ID-BEARING rows through the normal pipeline
           under their ORIGINAL exec ids — every consumer (engine
           ``apply_fill``, checkpoint replay, executions insert's partial
           unique index) dedupes by exec id, so a consumer that already
           saw a row ignores it and one that missed it applies it once.
           ID-LESS rows (Walutomat) are NOT republished: after cumulative
           absorption no identity-shaped key can correlate the
           republished partition with what a live engine already applied
           (the venue partition and the published partition legitimately
           differ), so any republish risks double-application. Their
           cumulative counts toward the committed seed as shown; the
           durable rows themselves heal an engine that missed them at
           its next checkpoint replay, and that residual is logged
           loudly.
        5. Emit the remaining venue-ahead-of-durable gap as a recon
           corrective (stable synthetic id), then for terminal orders the
           terminal execution — both through the same pipeline recon uses
           at steady state, so recovery and recon converge on identical
           emissions instead of recovery hiding state.

        Args:
            db_order: Order row from DB recovery query.
            exchange_by_id: Map of exchange_order_id to ExchangeOrderSnapshot.
            exchange_name: Exchange name for logging.

        Returns:
            True if order was recovered into (or parked in) pending state;
            False for skipped rows and orders that went terminal.
        """
        self._require_exchange_client()
        client_order_id = db_order.get("client_order_id", "")
        if not client_order_id:
            return False
        db_order, exchange_order_id, pre_resolved = await self._ensure_recovery_venue_order_id(
            db_order, exchange_by_id, exchange_name
        )
        if await self._restore_confirmed_terminal(db_order, exchange_name):
            return client_order_id in self.pending_orders
        db_order, _ = _terminal_recovery_types(db_order)
        OrderSideEnum(db_order["side"])
        seeds = await self._read_recovery_watermarks(
            client_order_id,
            db_order["public_id"],
            OrderIdentityScope(
                exchange=exchange_name,
                instrument=db_order["instrument"],
                mode=db_order.get("mode") or ExecutionModeEnum.LIVE,
                wallet_public_id=db_order.get("wallet_public_id") or self.wallet_public_id,
                exchange_order_id=exchange_order_id,
                instrument_public_id=db_order.get("instrument_public_id"),
                order_public_id=db_order["public_id"],
            ),
            db_order.get("filled_size"),
        )
        snapshot, classification = (
            self._recovery_verdict(pre_resolved)
            if pre_resolved is not None
            else await self._resolve_recovery_snapshot(
                exchange_order_id, db_order, exchange_by_id, exchange_name
            )
        )
        if client_order_id in self.pending_orders:
            return True
        pending, fill_rows = self._register_recovered_pending(
            db_order,
            exchange_order_id,
            snapshot,
            seeds,
            exchange_name,
        )
        replayed = {
            row["exec_id"]
            for row in fill_rows
            if row["exec_id"] and row["exec_id"] not in self._seen_exec_ids
        }
        async with pending.fill_lock:
            try:
                if classification == "open":
                    await self._republish_adopted_acceptance(
                        pending, client_order_id, exchange_order_id, exchange_name
                    )
                await self._republish_recovery_fill_rows(
                    fill_rows, exchange_order_id, pending, exchange_name, lock_held=True
                )
                if pending.execution_backfill_pending:
                    pending.execution_backfill_pending = (
                        not await self._backfill_missing_executions(pending, exchange_name)
                    )
                    if not pending.execution_backfill_pending:
                        await self._sync_backfilled_order_filled_size(pending)
            except BaseException:
                if self.pending_orders.get(client_order_id) is pending:
                    self._roll_back_restore(pending, exchange_order_id, replayed)
                raise
        await self._flush_orphaned_inline(exchange_order_id)
        return await self._finish_recovered_order(
            client_order_id,
            exchange_order_id,
            snapshot,
            classification,
            exchange_name,
        )

    def _register_recovered_pending(
        self,
        db_order: OrderRow,
        exchange_order_id: str,
        snapshot: ExchangeOrderSnapshot | None,
        seeds: _RecoveryWatermarks | None,
        exchange_name: OrderExchange,
    ) -> tuple[PendingOrderState, list[VenueEventRow]]:
        """Create and register the pending state for one recovery row.

        Unreadable durable fill rows block the order. A venue snapshot can be
        stale, so seeding from it could publish a fill a second time.
        """
        client_order_id = db_order["client_order_id"]
        recorded_plane_unread = seeds is None
        if seeds is None:
            seeds = _RecoveryWatermarks(0.0, 0.0, [], {}, set(), "the venue_events read failed")
        pending = PendingOrderState(
            request=self._build_recovered_request(db_order, client_order_id, exchange_name),
            db_order_id=db_order.get("id"),
            order_public_id=db_order["public_id"],
            instrument_public_id=db_order.get("instrument_public_id"),
            exchange_order_id=exchange_order_id,
            recovered=True,
            published_total_record=db_order.get("filled_size"),
        )
        self._apply_recovery_watermarks(pending, seeds, exchange_name)
        pending.recorded_plane_unread = recorded_plane_unread
        self.pending_orders[client_order_id] = pending
        self.client_by_exchange[exchange_order_id] = client_order_id
        return pending, seeds.fill_rows

    def _apply_recovery_watermarks(
        self, pending: PendingOrderState, seeds: _RecoveryWatermarks, exchange_name: OrderExchange
    ) -> None:
        """Restore both fee planes and queue recorded rows in cumulative order.

        An unproven prefix blocks the order instead: nothing is queued, so no
        replay or corrective can publish a fill a second time. A durable row
        that is neither published nor queued counts as shown on both fee
        planes, so the next cumulative fee publishes what its row records.
        """
        pending.last_seen_cum_qty = seeds.last_seen_cum_qty
        pending.last_recorded_cum_qty = seeds.last_recorded_cum_qty
        pending.last_recorded_fee = self._sum_row_fees(seeds.fill_rows)
        pending.last_published_fee = dict(seeds.published_fees)
        pending.published_exec_ids = seeds.published_exec_ids
        pending.recorded_exec_ids = {row["exec_id"] for row in seeds.fill_rows if row["exec_id"]}
        pending.has_idless_recorded_fills = any(not row["exec_id"] for row in seeds.fill_rows)
        pending.unpublished_fills = {}
        pending.unpublished_fees = {}
        pending.recovery_blocked = seeds.blocked_reason
        pending.recorded_plane_unread = False
        if seeds.needs_execution_backfill:
            pending.execution_backfill_pending = True
        if seeds.blocked_reason is not None:
            logger.critical(
                f"[{exchange_name}] Fill recovery BLOCKED for "
                f"{pending.request.client_order_id}: {seeds.blocked_reason}. The "
                f"published fills cannot be proven by exec id, so nothing more is "
                f"published for this order: no replay, no corrective, and new fills "
                f"are recorded but not booked. Reconciliation retries the proof each "
                f"cycle; operator attention required (docs/operations.md, blocked "
                f"fill recovery)"
            )
            return
        self._absorb_idless_recovery_fills(
            pending.request.client_order_id, pending, seeds.fill_rows, exchange_name
        )
        self._seed_unpublished_fills(pending, seeds.fill_rows)
        self._count_unqueued_row_fees(pending, seeds.fill_rows)

    def _count_unqueued_row_fees(
        self, pending: PendingOrderState, fill_rows: list[VenueEventRow]
    ) -> None:
        """Count each durable row's fee as published unless it is proven published or queued.

        An absorbed id-less row and a non-advancing row are never replayed.
        Their fees already count in the recorded fee plane, so they must count
        in the published plane too, or a later cumulative fee would publish a
        different amount than its durable row records.
        """
        seen: set[str] = set()
        for row in fill_rows:
            exec_id = row["exec_id"]
            if exec_id:
                if exec_id in seen:
                    continue
                seen.add(exec_id)
                if exec_id in pending.published_exec_ids or exec_id in pending.unpublished_fills:
                    continue
            fee, asset = self._recorded_fee(row)
            if fee:
                pending.last_published_fee[asset] = pending.last_published_fee.get(asset, 0.0) + fee

    def _absorb_idless_recovery_fills(
        self,
        client_order_id: str,
        pending: PendingOrderState,
        fill_rows: list[VenueEventRow],
        exchange_name: OrderExchange,
    ) -> None:
        """Count id-less recovered fills as shown before id-bearing republish."""
        last_seen = pending.last_seen_cum_qty
        idless_cum_max = 0.0
        for row in fill_rows:
            row_cum = row["cum_fill_size"]
            if (
                row_cum is not None
                and not row["exec_id"]
                and not covers_fill_quantity(last_seen, row_cum)
            ):
                idless_cum_max = max(idless_cum_max, row_cum)
        if not covers_fill_quantity(last_seen, idless_cum_max):
            pending.last_seen_cum_qty = max(pending.last_seen_cum_qty, idless_cum_max)
            logger.warning(
                f"[{exchange_name}] Recovery: {client_order_id} has id-less "
                f"recorded fills up to cum={idless_cum_max} that cannot be "
                f"safely republished (no venue exec id; after cumulative "
                f"absorption no identity key can correlate what a live "
                f"engine already applied) - counted as shown BEFORE the "
                f"id-bearing republish so a later row's cum-anchored delta "
                f"cannot re-absorb them; a coordinator that missed their "
                f"publish heals at its next restart via checkpoint replay"
            )

    async def _republish_recovery_fill_rows(
        self,
        fill_rows: list[VenueEventRow],
        exchange_order_id: str,
        pending: PendingOrderState,
        exchange_name: OrderExchange,
        *,
        lock_held: bool = False,
    ) -> None:
        """Stop at a failed publish so the next row cannot absorb its quantity.

        Args:
            fill_rows: Durable ``fill_observed`` rows in order.
            exchange_order_id: Venue order ID.
            pending: Recovered pending state.
            exchange_name: Executor exchange name.
            lock_held: True when the caller already holds ``pending.fill_lock``.
        """
        if pending.recovery_blocked is not None:
            return
        client_id = pending.request.client_order_id
        for row in fill_rows:
            if self.pending_orders.get(client_id) is not pending:
                return
            row_cum = row["cum_fill_size"]
            if row_cum is None:
                continue
            if covers_fill_quantity(pending.last_seen_cum_qty, row_cum):
                self._register_seen_exec_id(row["exec_id"])
            else:
                update = self._unpublished_fill_update(
                    row, exchange_order_id, pending.request, exchange_name
                )
                if lock_held:
                    await self._apply_correlated_execution(
                        update, exchange_order_id, client_id, pending.request, exchange_name
                    )
                else:
                    await self._process_execution(update)
                if not covers_fill_quantity(pending.last_seen_cum_qty, row_cum):
                    return

    async def _republish_adopted_acceptance(
        self,
        live_pending: PendingOrderState,
        client_order_id: str,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> None:
        """Republish adoption-shaped ACCEPTED for a venue-open recovered order."""
        republished = await self._publish_order_status(
            live_pending.request,
            OrderEventEnum.ACCEPTED,
            exchange_order_id,
            reason=_ADOPTED_REARM_REASON,
        )
        if not republished:
            live_pending.adopted_accept_publish_pending = True
            logger.warning(
                f"[{exchange_name}] Recovery: adoption ACCEPTED republish failed "
                f"for {client_order_id} — parked for the recon loop"
            )

    async def _finish_recovered_order(
        self,
        client_order_id: str,
        exchange_order_id: str,
        snapshot: ExchangeOrderSnapshot | None,
        classification: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Project recovered terminal state or leave the order tracked.

        Venue-verified-OPEN recovered orders additionally republish the
        adoption-shaped ACCEPTED (``reason="adopted"``, #155) BEFORE any
        fill-gap emission: startup recovery re-inserts DB-active orders
        into ``pending_orders`` ahead of the ghost sweep (which then
        skips them), so without this publish an executor crash would
        permanently strand the running engine's re-arm signal. The
        publish precedes the fill-gap corrective so accepted/fill
        ordering stays coherent and the entry cannot have been popped by
        a completing gap emission. Duplicates are absorbed engine-side
        (exact-match refresh / in-flight skip), and the one-shot-per-
        restart cadence cannot starve the timeout valve. UNVERIFIABLE
        rows stay silent — re-arming a possibly-dead order's guard would
        block honest emission; they remain on the ambiguous-verify
        track.
        """
        if classification == "unverifiable":
            logger.warning(
                f"[{exchange_name}] Recovery: order {client_order_id} parked with DB "
                f"seeds - venue unverifiable, recon will retry"
            )
            return True
        if snapshot is None:
            raise RuntimeError("Recovery classification requires a venue snapshot")
        live_pending = self.pending_orders.get(client_order_id)
        if live_pending is not None and (
            not self._corrective_committed(live_pending, snapshot)
            or live_pending.recovery_blocked is not None
            or live_pending.unpublished_fills
            or self._has_unresolved_fill_frames(exchange_order_id)
        ):
            gap_result = await self._reconcile_fill_gap(
                exchange_name, exchange_order_id, live_pending, snapshot
            )
            if gap_result == "deferred":
                logger.warning(
                    f"[{exchange_name}] Recovery: terminal for {exchange_order_id} HELD "
                    f"— the fill-gap corrective deferred (a transient fee-source "
                    f"failure or a blocked fill recovery); the recon loop retries and "
                    f"projects the terminal after"
                )
                return True
        if classification == "terminal":
            terminal_pending = self.pending_orders.get(client_order_id)
            if terminal_pending is not None:
                if terminal_pending.execution_backfill_pending:
                    return True
                await self._emit_disappeared_terminal(
                    exchange_name, exchange_order_id, terminal_pending, snapshot
                )
            return client_order_id in self.pending_orders
        return True

    def _published_recovery_evidence(
        self,
        execs: list[ExecutionRow],
        fill_rows: list[VenueEventRow],
        *,
        checkpoint: CheckpointFillWatermark | None = None,
    ) -> tuple[dict[str, float], set[str]]:
        """Recover the fee totals and their execution identities together.

        A later insert can succeed after an earlier one failed. Its size can
        match or exceed the missing fill's size. An execution ID proves
        which fill published. The local cache or the active engine checkpoint
        can also prove publication when this process logged the durable fill
        and its execution insert failed.
        """
        totals: dict[str, float] = {}
        counted: set[str] = set()
        for execution_row in execs:
            if exec_id := execution_row.get("exec_id"):
                counted.add(exec_id)
            fee = execution_row.get("fee") or 0.0
            if not fee:
                continue
            asset = execution_row.get("fee_asset") or ""
            totals[asset] = totals.get(asset, 0.0) + fee
        for row in fill_rows:
            exec_id = row["exec_id"]
            if not exec_id or exec_id in counted:
                continue
            booked = exec_id in self._seen_exec_ids or (
                checkpoint is not None and is_fill_booked_by_checkpoint(checkpoint, row)
            )
            if not booked:
                continue
            counted.add(exec_id)
            fee, asset = self._recorded_fee(row)
            if asset or fee:
                totals[asset] = totals.get(asset, 0.0) + fee
        return totals, counted

    @staticmethod
    def _unproven_publication(
        execs: list[ExecutionRow], fill_rows: list[VenueEventRow]
    ) -> str | None:
        """Name the first published quantity that its own durable fill row cannot explain.

        A replay under the fill's own ID is exact because consumers dedupe
        by that ID. A quantity published under another ID is not: a
        cumulative poll or corrective can absorb an earlier fill, and an
        execution without an ID proves nothing. A zero-size execution
        publishes no quantity.
        """
        row_sizes: dict[str, float] = {}
        for row in fill_rows:
            exec_id = row["exec_id"]
            if exec_id and exec_id not in row_sizes:
                row_sizes[exec_id] = row.get("fill_size") or 0.0
        published: dict[str, float] = {}
        for execution_row in execs:
            size = execution_row.get("size") or 0.0
            if size <= 1e-12:
                continue
            exec_id = execution_row.get("exec_id")
            if not exec_id:
                return f"an execution without an exec id published {size}"
            published[exec_id] = published.get(exec_id, 0.0) + size
        for exec_id, size in published.items():
            row_size = row_sizes.get(exec_id, 0.0)
            if size > row_size + 1e-9 * max(1.0, size, row_size):
                return (
                    f"execution {exec_id} published {size} against its durable row "
                    f"of {row_size}"
                )
        return None

    @staticmethod
    def _unexplained_published_total(
        execs: list[ExecutionRow],
        published_total_record: float | None,
        *,
        proven_prefix: float = 0.0,
    ) -> str | None:
        """Name a published total that durable executions and booked-fill proofs cannot explain.

        Only a successful publish writes the order row's filled quantity, so
        it records what reached the engine. When it exceeds both the persisted
        executions and the exact booked-fill prefix proven by durable
        ``venue_events`` + ``order_booked_fills``, a fill or corrective
        published under an untracked identity, so replaying a recorded fill
        could book it twice. Without a record there is nothing to compare.
        """
        if published_total_record is None:
            return None
        explained = max(sum(row.get("size") or 0.0 for row in execs), proven_prefix)
        if published_total_record <= explained + 1e-9 * max(1.0, published_total_record):
            return None
        return (
            f"the order row records {published_total_record} published but the "
            f"executions explain only {explained}"
        )

    @staticmethod
    def _first_rows_by_exec_id(fill_rows: list[VenueEventRow]) -> list[VenueEventRow]:
        """Keep each execution ID's first durable row and every id-less row.

        A redelivered fill can write a second row under the same ID. For a
        delta-only fill that row carries a fabricated, larger cumulative.
        """
        seen: set[str] = set()
        kept: list[VenueEventRow] = []
        for row in fill_rows:
            exec_id = row["exec_id"]
            if exec_id:
                if exec_id in seen:
                    continue
                seen.add(exec_id)
            kept.append(row)
        return kept

    @classmethod
    def _durable_fill_max(cls, fill_rows: list[VenueEventRow]) -> float:
        """Return the highest recorded cumulative across first rows per execution ID."""
        return max(
            (
                row["cum_fill_size"]
                for row in cls._first_rows_by_exec_id(fill_rows)
                if row["cum_fill_size"] is not None
            ),
            default=0.0,
        )

    @classmethod
    def _published_fill_prefix(
        cls, fill_rows: list[VenueEventRow], published_exec_ids: set[str]
    ) -> float:
        """Advance through ordered first rows until the first fill without publication evidence."""
        last_seen = 0.0
        for row in cls._first_rows_by_exec_id(fill_rows):
            cum = row["cum_fill_size"]
            if cum is None or cum <= last_seen + 1e-12:
                continue
            if row["exec_id"] not in published_exec_ids:
                break
            last_seen = cum
        return last_seen

    @staticmethod
    def _sum_row_fees(fill_rows: list[VenueEventRow]) -> dict[str, float]:
        """Sum durable fill-row fees PER CURRENCY with exec-id dedupe.

        Watermark seeding input: venue_events is append-only with no
        exec-id uniqueness — a redelivered fill re-writes its row under
        the SAME exec id and replay dedupes by that id, so a raw sum
        would inflate the fee watermark and suppress future
        cumulative-fee deltas. Id-less rows each count: replay applies
        them via distinct fallback keys. Keyed by fee asset because the
        watermarks are per-currency (#145 P2-5: scalar watermarks
        subtracted USD-equivalent fees from EUR commissions).

        Args:
            fill_rows: The order's durable fill rows.

        Returns:
            Deduplicated signed fee totals keyed by fee asset.
        """
        seen: set[str] = set()
        totals: dict[str, float] = {}
        for row in fill_rows:
            exec_id = row["exec_id"]
            if exec_id:
                if exec_id in seen:
                    continue
                seen.add(exec_id)
            fee = row["fee"] or 0.0
            if not fee:
                continue
            asset = row["fee_asset"] or ""
            totals[asset] = totals.get(asset, 0.0) + fee
        return totals

    @staticmethod
    def _cumulative_recovery_fills(rows: list[VenueEventRow]) -> list[VenueEventRow]:
        """Filter scoped fill rows to cumulative fills in cumulative-then-id order."""
        matched = [row for row in rows if row["cum_fill_size"] is not None]
        return sorted(matched, key=lambda row: (row["cum_fill_size"] or 0.0, row.get("id", 0)))

    async def _read_recovery_watermarks(
        self,
        client_order_id: str,
        order_public_id: str,
        scope: OrderIdentityScope,
        published_total_record: float | None = None,
    ) -> _RecoveryWatermarks | None:
        """Seed published quantity from the contiguous prefix proven by identity.

        All proven fees, including fills after an execution insert hole,
        count immediately. Replay advances quantity past those later fills
        once it has repaired the hole. A failed executions read, any
        published quantity that its own durable row cannot explain, or an
        order-row published total (``published_total_record``) above the
        published executions sets ``blocked_reason``: replaying then could
        book a fill twice. An
        unreadable durable plane returns None. Repositories without a
        durable plane use the execution size sum for both quantity seeds.
        The executions read is clock-free, like the order and fill-row reads:
        a venue-stamped execution ahead of the local clock still proves
        its fill.
        """
        repository = self._require_repository()
        exchange_name = scope.exchange
        now = datetime.now(UTC)
        if not isinstance(repository, SQLAlchemyRepository):
            try:
                execs = await repository.get_executions_for_order(order_public_id, now)
                exec_sum = sum(e["size"] for e in execs)
                exec_fees, published_exec_ids = self._published_recovery_evidence(execs, [])
            except Exception as e:
                logger.warning(
                    f"[{exchange_name}] Recovery: executions unreadable for {client_order_id}: {e}"
                )
                exec_sum = 0.0
                exec_fees = {}
                published_exec_ids = set()
            return _RecoveryWatermarks(exec_sum, exec_sum, [], exec_fees, published_exec_ids)
        scoped_identity = replace(
            scope,
            order_public_id=scope.order_public_id or order_public_id or None,
        )
        try:
            raw_fill_rows = await repository.get_fill_venue_events_for_order_identity(
                client_order_id,
                scoped_identity.wallet_public_id,
                scoped_identity.mode,
                scoped_identity.exchange,
                scoped_identity,
            )
        except Exception as e:
            logger.error(
                f"[{exchange_name}] Recovery: venue_events unreadable for {client_order_id}: {e}"
            )
            return None
        fill_rows = self._cumulative_recovery_fills(raw_fill_rows)
        durable_max = self._durable_fill_max(fill_rows)
        exec_read_error: str | None = None
        try:
            execs = await repository.get_executions_for_order(order_public_id, now, clock_free=True)
        except Exception as e:
            execs = []
            exec_read_error = f"the executions read failed: {e}"
        checkpoint: CheckpointFillWatermark | None = None
        if scope.mode == ExecutionModeEnum.LIVE and self._has_unpersisted_fill_row(
            execs, fill_rows
        ):
            checkpoint = await self._load_checkpoint_watermark_safe(
                repository,
                wallet_public_id=scope.wallet_public_id,
                exchange=scope.exchange,
                client_order_id=client_order_id,
            )
        exec_fees, published_exec_ids = self._published_recovery_evidence(
            execs, fill_rows, checkpoint=checkpoint
        )
        proven_prefix = self._published_fill_prefix(fill_rows, published_exec_ids)
        persisted_exec_ids = {str(row["exec_id"]) for row in execs if row.get("exec_id")}
        needs_backfill = exec_read_error is None and bool(published_exec_ids - persisted_exec_ids)
        blocked_reason = (
            exec_read_error
            or self._unproven_publication(execs, fill_rows)
            or self._unexplained_published_total(
                execs, published_total_record, proven_prefix=proven_prefix
            )
        )
        return _RecoveryWatermarks(
            proven_prefix,
            durable_max,
            fill_rows,
            exec_fees,
            published_exec_ids,
            blocked_reason,
            needs_backfill,
        )

    async def _resolve_recovery_snapshot(
        self,
        exchange_order_id: str,
        db_order: OrderRow,
        exchange_by_id: dict[str, ExchangeOrderSnapshot],
        exchange_name: OrderExchange,
    ) -> tuple[ExchangeOrderSnapshot | None, str]:
        """Resolve the venue snapshot for a recovering order and classify it.

        Returns:
            ``(snapshot, classification)`` with classification one of
            ``"open"`` / ``"terminal"`` / ``"unverifiable"`` (snapshot is
            None only for unverifiable).
        """
        exchange_client = self._require_exchange_client()
        if exchange_order_id in exchange_by_id:
            return exchange_by_id[exchange_order_id], "open"
        try:
            snap = await exchange_client.get_order(exchange_order_id, symbol=db_order["instrument"])
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] Recovery: cannot verify order "
                f"{exchange_order_id} on exchange: {e}"
            )
            return None, "unverifiable"
        return self._recovery_verdict(snap)

    def _recovery_verdict(
        self, snapshot: ExchangeOrderSnapshot
    ) -> tuple[ExchangeOrderSnapshot | None, str]:
        """Classify a venue read at the recovery, and drop one that proves no final fill.

        A Futures cancel without a proven quantity must not close the order. As
        unverifiable it stays tracked, and reconciliation reviews its end.
        """
        if self._is_unproven_native_cancel(snapshot):
            return None, "unverifiable"
        return snapshot, _classify_recovery_snapshot(snapshot)

    async def _ensure_recovery_venue_order_id(
        self,
        db_order: OrderRow,
        exchange_by_id: dict[str, ExchangeOrderSnapshot],
        exchange_name: OrderExchange,
    ) -> tuple[OrderRow, str, ExchangeOrderSnapshot | None]:
        """Return a usable venue order ID, resolving legacy blank rows by client order ID.

        Checks the startup open-order map first, then queries the venue by scoped
        ``client_order_id`` and ``instrument`` so both open and already-terminal
        legacy rows recover. Transient venue or DB repair failures raise
        ``RuntimeError`` so reconciliation retries; unresolvable legacy rows raise
        ``ValueError`` (or adapter ``NotImplementedError``) so :meth:`_restore_failed`
        parks them durably for review.
        """
        existing_id = db_order.get("exchange_order_id")
        if _is_usable_venue_order_id(existing_id):
            return db_order, existing_id, None
        exchange_client = self._require_exchange_client()
        client_order_id = db_order["client_order_id"]
        instrument = db_order["instrument"]
        snapshot = next(
            (
                candidate
                for candidate in exchange_by_id.values()
                if candidate.client_order_id == client_order_id
                and candidate.symbol == instrument
                and _is_usable_venue_order_id(candidate.id)
            ),
            None,
        )
        if snapshot is None:
            snapshot = await exchange_client.find_order_by_client_id(
                client_order_id, symbol=instrument
            )
        if (
            snapshot is None
            or not _is_usable_venue_order_id(snapshot.id)
            or snapshot.symbol != instrument
            or (snapshot.client_order_id and snapshot.client_order_id != client_order_id)
        ):
            raise ValueError(
                f"Active order {client_order_id} on {exchange_name}/{instrument} has no "
                f"usable exchange_order_id and could not be resolved by client_order_id"
            )
        repaired_id = await self._repair_order_row_venue_id(
            db_order["id"], db_order["status"], snapshot.id, db_order.get("error")
        )
        if repaired_id is None:
            raise RuntimeError(
                f"Failed to persist repaired venue order ID {snapshot.id} for {client_order_id}"
            )
        repaired_order = cast(
            OrderRow, {**db_order, "id": repaired_id, "exchange_order_id": snapshot.id}
        )
        return repaired_order, snapshot.id, snapshot

    async def _repair_order_row_venue_id(
        self,
        db_order_id: int,
        existing_status: str,
        venue_order_id: str,
        existing_error: str | None = None,
    ) -> int | None:
        """Persist a repaired venue order ID while preserving status and error metadata."""
        if self.exchange_client is None:
            return None
        preserved = _preserved_exchange_order_status(existing_status)
        if preserved is not None:
            return await self.exchange_client._log_order_update_to_db(
                db_order_id=db_order_id,
                status=preserved,
                exchange_order_id=venue_order_id,
                error=existing_error,
            )
        if not isinstance(self.repository, SQLAlchemyRepository):
            return None
        try:
            now = datetime.now(UTC)
            return await self.repository.update_order(
                order_id=db_order_id,
                status=existing_status,
                updated_at=now,
                exchange_order_id=venue_order_id,
                error=existing_error,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence("orders"),
                timestamp=now,
            )
        except Exception as exc:
            logger.warning(
                f"[{self._get_exchange_name()}] Failed to repair venue order ID on row "
                f"{db_order_id}: {exc}"
            )
            return None

    def _build_recovered_request(
        self,
        db_order: OrderRow,
        client_order_id: str,
        exchange_name: OrderExchange,
    ) -> OrderRequestData:
        """Reconstruct the order request facade for a recovered order.

        Args:
            db_order: Order row from DB recovery query.
            client_order_id: Client order id of the recovering order.
            exchange_name: Exchange identifier.

        Returns:
            OrderRequestData carrying the recovered order's identity.
        """
        return OrderRequestData(
            public_id=db_order["public_id"],
            timestamp=db_order["timestamp"],
            session_id=db_order["session_id"],
            sequence_id=db_order["sequence_id"],
            strategy_id="recovered",
            instrument=db_order["instrument"],
            mode=(
                ExecutionModeEnum.LIVE
                if exchange_name != ExchangeEnum.PAPER
                else ExecutionModeEnum.PAPER
            ),
            side=cast(Any, db_order["side"]),
            order_type=cast(Any, db_order["order_type"]),
            quantity=db_order["size"],
            price=db_order.get("price"),
            leverage=db_order.get("leverage"),
            post_only=db_order.get("post_only", False),
            reduce_only=db_order.get("reduce_only", False),
            client_order_id=client_order_id,
            exchange=exchange_name,
            wallet_public_id=db_order.get("wallet_public_id") or self.wallet_public_id,
            operator_public_id=db_order.get("operator_public_id"),
        )

    @staticmethod
    def _recorded_fee(row: VenueEventRow) -> tuple[float, str]:
        """Preserve the recorded delta and its currency, even for zero or tiny fees."""
        return row["fee"] or 0.0, row["fee_asset"] or ""

    def _seed_unpublished_fills(
        self,
        pending: PendingOrderState,
        rows: list[VenueEventRow],
    ) -> None:
        """Queue the first durable row per execution beyond the published prefix."""
        seen: set[str] = set()
        seeded_cum = pending.last_seen_cum_qty
        for row in rows:
            exec_id = row["exec_id"]
            if not exec_id or exec_id in seen:
                continue
            seen.add(exec_id)
            cum = row["cum_fill_size"]
            if cum is not None and cum > seeded_cum + 1e-12:
                pending.unpublished_fees[exec_id] = self._recorded_fee(row)
                pending.unpublished_fills[exec_id] = row
                seeded_cum = cum

    def _unpublished_fill_update(
        self,
        row: ExecutionUpdate | VenueEventRow,
        exchange_order_id: str,
        request: OrderRequestData,
        exchange_name: OrderExchange,
    ) -> ExecutionUpdate:
        """Reuse the original frame or rebuild one from a recovered fill row.

        A recovered row carries its resolved fee directly. An in-process retry
        uses the execution ID to look up that same fee on the pending order.
        """
        if not isinstance(row, dict):
            return row
        fee, asset = self._recorded_fee(row)
        preserved_fees = _parse_fee_breakdown_payload(row.get("payload_json"))
        fees = (
            preserved_fees
            if preserved_fees is not None
            else ([ExecutionFeeBreakdown(asset=asset, quantity=fee)] if fee else None)
        )
        update = _RecoveredFillUpdate(
            order_id=exchange_order_id,
            exec_type="trade",
            exec_id=row["exec_id"],
            trade_id=_optional_trade_id_int(row.get("trade_id")),
            symbol=request.instrument,
            side=OrderSideEnum(request.side),
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=row["venue_timestamp"] or row["timestamp"],
            cum_qty=row["cum_fill_size"],
            last_qty=row["fill_size"],
            last_price=row["fill_price"],
            fees=fees,
            recorded_fee=(fee, asset),
        )
        logger.info(
            f"[{exchange_name}] Recovery: replaying recorded fill "
            f"{row['exec_id']} (cum={row['cum_fill_size']})"
        )
        return update

    async def _prepare_connected_execution_source(self, exchange_name: OrderExchange) -> None:
        """Prepare actual native ownership before recovery, private subscriptions or order tasks.

        The preparation never passes on a lost connection to the venue as such. So any lost
        connection that arrives here is the one to the database.

        Args:
            exchange_name: Established venue used in the existing lifecycle log context.
        """
        with database_outage_boundary():
            await prepare_native_execution_observation_capture(
                self.repository,
                self._require_exchange_client(),
                self._current_execution_route,
                self._tracker,
            )
        logger.info(
            f"ExchangeExecutorService[{exchange_name}]: Exchange client initialized with WebSocket"
        )

    async def _initialize_execution_client(self, exchange_name: OrderExchange) -> bool:
        """Prepare the actual client and durable source sink before entering its lifecycle.

        Args:
            exchange_name: Established executor venue used by credential and socket setup.

        Returns:
            Whether the actual created client supports a private execution stream.
        """
        await self._initialize_settings()
        await self._resolve_credentials(exchange_name)
        self._client_context_active = False
        self.exchange_client = self._create_exchange_client()
        self.exchange_client.set_tracker(self._tracker)
        self._install_execution_observation_capture()
        self._setup_zmq_sockets(exchange_name)
        return self.exchange_client.supports_websocket_executions

    def _create_supervised_tasks(self, supports_ws: bool) -> list[asyncio.Task[None]]:
        """Spawn supervised order, heartbeat, execution-stream, recon, and observer loops.

        Args:
            supports_ws: Whether the connected exchange client supports WebSocket executions.

        Returns:
            List of spawned asyncio tasks for ``start()`` to await and cancel on exit.
        """
        tasks = [
            asyncio.create_task(
                self._supervise_loop(
                    "order_handler",
                    self._order_handler,
                    pre_respawn=self._rebuild_order_subscriber,
                )
            ),
            asyncio.create_task(self._supervise_loop("heartbeat", self._heartbeat_loop)),
        ]
        if supports_ws:
            tasks.append(asyncio.create_task(self._supervise_execution_stream()))
        tasks.append(
            asyncio.create_task(
                self._supervise_loop("reconciliation", self._reconciliation_handler)
            )
        )
        if isinstance(self.exchange_client, ExchangeClientBase) and (
            self.exchange_client.balance_capability is not CapabilityStatus.UNSUPPORTED
            or self.exchange_client.position_capability is CapabilityStatus.SUPPORTED
        ):
            self._portfolio_reconciliation_dispatch_open = True
            account_observer_task = asyncio.create_task(
                self._supervise_loop("account_observer", self._account_observer_handler)
            )
            self._account_observer_tasks.add(account_observer_task)
            account_observer_task.add_done_callback(self._account_observer_tasks.discard)
            tasks.append(account_observer_task)
        return tasks

    async def _run_supervised_tasks(self, supports_ws: bool) -> None:
        """Run the supervised loops until one of them ends the executor.

        Args:
            supports_ws: Whether the connected exchange client supports WebSocket executions.
        """
        try:
            tasks = self._create_supervised_tasks(supports_ws)
            try:
                await asyncio.gather(*tasks)
            except asyncio.CancelledError:
                logger.info(f"ExchangeExecutorService[{self._get_exchange_name()}] tasks cancelled")
                raise
            finally:
                self._portfolio_reconciliation_dispatch_open = False
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        except Exception:
            await self.stop()
            raise

    def _release_zmq_resources(self) -> None:
        """Close ZMQ sockets with LINGER 0, terminate context, and clear references.

        ``start()`` allocates ``context``, ``subscriber``, ``publisher``,
        and ``msg_publisher`` in ``_setup_zmq_sockets`` before entering
        ``async with exchange_client:`` and before ``running`` becomes
        True. When connect or startup preparation raises, ``running``
        stays False; releasing ZMQ resources unconditionally here (rather
        than only when ``running`` is True) prevents leaking the Context,
        its I/O thread, and the unbounded ``rcvhwm=0`` SUB socket across
        connect-failure restart loops. Clearing every reference to
        ``None`` keeps repeated ``stop()`` calls idempotent. The context
        is destroyed with ``linger=0`` rather than terminated: ``term()``
        blocks the event loop until every socket of the context is
        closed, so a socket that escaped the explicit closes above would
        hang this release path forever, while ``destroy`` closes any
        straggler first.

        A notice that was queued after the drain in ``stop()`` can't be sent any
        more, so it is cancelled. A notice that never began can't forget its
        order itself, and a restarted service must report that order again.
        """
        for notice in self._portfolio_drift_notification_tasks:
            notice.cancel()
        self._unmatched_fills.clear()
        self._waiting_commands.clear()
        if self.subscriber is not None:
            self.subscriber.setsockopt(zmq.LINGER, 0)
            self.subscriber.close()
            self.subscriber = None
        if self.publisher is not None:
            self.publisher.setsockopt(zmq.LINGER, 0)
            self.publisher.close()
            self.publisher = None
        if self.msg_publisher is not None:
            self.msg_publisher = None
        if self.context is not None:
            self.context.destroy(linger=0)
            self.context = None

    async def start(self) -> None:
        """Start the execution service and subscribe to order topics.

        ``running`` is set BEFORE recovery on purpose: recovery republishes
        recorded-but-unpublished fills and emits gap correctives through
        the normal pipeline, and ``_publish_execution`` refuses to send
        while ``running`` is False. No task observes the flag early —
        every loop task spawns only after recovery returns. If startup
        fails before ``running`` becomes True, any ZMQ sockets and
        context allocated during setup are released before re-raising so
        retry loops cannot leak ZMQ resources even when a caller omits
        ``stop()``.

        A venue that is away or busy doesn't end the start. It waits and
        tries again, see :mod:`snapper.messaging.executors.patient_start`.
        A stop during that wait ends the start without an error.
        """
        exchange_name = self._get_exchange_name()
        set_log_context(f"exec:{exchange_name}")
        if self.running:
            logger.warning(f"{exchange_name} execution service already running")
            return
        self._portfolio_reconciliation_dispatch_open = False
        self._patient_start.begin()
        try:
            supports_ws = await self._initialize_execution_client(exchange_name)
            prefer_vpn = await initialize_executor_egress(self._settings_service)
            exchange_client = self._require_exchange_client()
            self._client_context_active = True
            try:
                with executor_egress_scope(
                    exchange=exchange_name, operation="client_lifecycle", prefer_vpn=prefer_vpn
                ):
                    async with self._overdue_start_reports(), exchange_client:
                        if not await self._patient_start.repeat_while_away(
                            partial(self._prepare_connected_execution_source, exchange_name),
                            exchange_name,
                        ):
                            self._release_zmq_resources()
                            return
                        self.running = True
                        self._patient_start.end()
                        self._task_last_pass["reconciliation"] = time.monotonic()
                        await self._recover_pending_orders(exchange_name)
                        await self._refresh_kraken_wallet_exposure()
                        await self._run_supervised_tasks(supports_ws)
            finally:
                try:
                    await self._close_and_drain_portfolio_reconciliation()
                finally:
                    self._client_context_active = False
        except BaseException:
            if not self.running:
                self._release_zmq_resources()
            raise
        finally:
            self._patient_start.end()

    async def stop(self) -> None:
        """Stop the execution service and close ZMQ connections.

        The account observer is cancelled and awaited before observer-owned
        reconciliation, precision-evidence, and publication work is drained.
        When ``running`` is True, the running flag is cleared and logged, and
        :meth:`_release_zmq_resources` then runs unconditionally — even when
        ``running`` is False — so ZMQ sockets and context created before a
        failed connect are still closed and cleared idempotently. The
        exchange client is disconnected as an idempotent FALLBACK — but
        ONLY when ``start()`` does not currently own the client
        (``_client_context_active`` False). ``start()`` claims ownership
        BEFORE entering ``async with`` — i.e. before ``connect()`` even
        begins — and releases it in a ``finally`` after the context has
        fully unwound. Disconnecting here while ownership is held would
        either close the REST pool under an in-flight ``connect()``
        (whose success would then leave the service running with a
        permanently closed pool) or tear the pool and ccxt session
        under an order handler or reconciliation cycle mid-call — a
        transport-class error on a live submit must classify as
        ambiguous (parked UNKNOWN), never be provoked by our own
        teardown. The fallback exists because without it a crash
        between client creation and ownership claim, or a start that
        never ran, would leak the client's ccxt session, WebSocket
        client, and bounded REST thread pool on every launcher
        fresh-instance restart (P1-3 multiplier). It runs even when
        ``running`` is already False, provided a client object exists;
        ``disconnect()`` is idempotent on both venues. Accepted
        residual: a wedged unwind that never reaches ``__aexit__`` is
        not healed here — loop supervision and bounded cycles own that.

        A start that waits for its venue ends at once.
        """
        self._patient_start.stop()
        for retry in tuple(self._live_halt_retry_tasks):
            retry.cancel()
        await self._cancel_and_drain_account_observer()
        await self._close_and_drain_portfolio_reconciliation()
        if self.running:
            self.running = False
            exchange_name = self._get_exchange_name()
            logger.info(f"ExchangeExecutorService[{exchange_name}] stopped")
        self._release_zmq_resources()
        self._drop_unrecorded_order_terminals_on_stop()
        client = self.exchange_client
        if client is not None and not self._client_context_active:
            try:
                await client.disconnect()
            except Exception as exc:
                logger.warning(
                    f"ExchangeExecutorService[{self._get_exchange_name()}]: "
                    f"fallback exchange-client disconnect failed: {exc!r}"
                )

    def _drop_unrecorded_order_terminals_on_stop(self) -> None:
        """Drop and warn on any held order terminals still unrecorded at shutdown."""
        if self._unrecorded_order_terminals:
            exchange_name = self._get_exchange_name()
            for client_order_id, held_params in list(self._unrecorded_order_terminals.items()):
                self._unrecorded_order_terminals.pop(client_order_id, None)
                self._record_unrecorded_order_terminal_drop(
                    client_order_id,
                    held_params,
                    exchange_name,
                    "executor stopped before retry completed",
                )
        self._unrecorded_order_terminal_dropped_cids.clear()
        self._requested_cancel_terminal_held_cids.clear()

    async def _dispatch_command(
        self, parsed_suffix: str, payload_str: str, exchange_name: OrderExchange, instrument: str
    ) -> None:
        """Dispatch a parsed order command to its handler.

        Args:
            parsed_suffix: Command suffix (submit, cancel, replace).
            payload_str: JSON payload string.
            exchange_name: Exchange name from topic.
            instrument: Instrument from topic.
        """
        handler_map = {
            OrderCommandEnum.SUBMIT.value: self._handle_submit_command,
            OrderCommandEnum.CANCEL.value: self._handle_cancel_command,
            OrderCommandEnum.REPLACE.value: self._handle_replace_command,
        }
        handler = handler_map.get(parsed_suffix)
        if handler:
            await handler(payload_str, exchange_name, instrument)
        else:
            logger.debug(f"Ignoring unknown command suffix: {parsed_suffix}")

    async def _route_message(
        self, topic_str: str, payload_str: str, exchange_name: OrderExchange, commands_prefix: str
    ) -> None:
        """Route a received ZMQ message to the appropriate handler.

        Args:
            topic_str: ZMQ topic string.
            payload_str: Decoded payload string.
            exchange_name: Exchange name for this executor.
            commands_prefix: Expected command topic prefix.
        """
        if topic_str.startswith(commands_prefix):
            parsed = parse_order_command_topic(topic_str)
            if parsed is None:
                logger.warning(f"Malformed command topic: {topic_str}")
                return
            await self._dispatch_command(
                parsed.suffix, payload_str, exchange_name, parsed.instrument
            )
        elif topic_str == "system.symbol_aliases":
            self._handle_symbol_alias_update(payload_str)
        elif topic_str == "system.settings":
            await self._handle_settings_update(payload_str)
        else:
            logger.warning(f"Received message on unexpected topic: {topic_str}")

    async def _order_handler(self) -> None:
        """Process incoming order commands from ZMQ subscription.

        Dispatches to appropriate handler based on command suffix:
        - .submit -> _process_order (OrderRequestData)
        - .cancel -> _process_cancel (OrderCancelData)
        - .replace -> _process_replace (OrderReplaceData)

        Topic invariant enforced: topic parts must match payload fields.

        Commands run one after another. An exit goes before cancels in other
        assets, see :class:`WaitingCommands`. The command that is being
        handled is never interrupted.
        """
        exchange_name = self._get_exchange_name()
        commands_prefix = order_commands_prefix(exchange_name)
        while self.running:
            if not self.subscriber:
                await asyncio.sleep(0.1)
                continue
            await self._receive_waiting_commands(self.subscriber)
            if not self.running or not self._waiting_commands:
                await asyncio.sleep(0)
                continue
            command = self._waiting_commands.take_next()
            self._order_inflight_started = time.monotonic()
            try:
                if command.topic.startswith(commands_prefix):
                    self._order_generation += 1
                if command.message is not None:
                    self._gap_detector.check(
                        command.topic,
                        command.message.session_id,
                        command.message.sequence_id,
                        wallet_public_id=getattr(command.message, "wallet_public_id", "") or "",
                    )
                await self._route_message(
                    command.topic, command.payload, exchange_name, commands_prefix
                )
            except Exception as e:
                if self.running:
                    logger.error(f"Error handling order: {e}")
            finally:
                self._order_inflight_started = None

    async def _receive_waiting_commands(self, subscriber: ValidatedSubscriber) -> None:
        """Take over the frames that have arrived, and wait for one only if there is none.

        The frames stay with the executor, so a respawn of the handler doesn't lose them.
        Nothing is taken over after a stop, not even a frame that arrives at that moment.

        It ends when there is no more room, even if the socket holds more frames. Frames
        that can't be read use up room too. So a socket that always has another frame can't
        keep the handler from its work. The other frames wait in the socket, and the handler
        sees an exit among them only when enough commands before it are done.

        Args:
            subscriber: Socket of the order commands.
        """
        for _ in range(self._waiting_commands.room):
            if self._waiting_commands and not subscriber.has_pending():
                return
            command = await self._receive_command(subscriber)
            if not self.running:
                return
            if command is not None:
                self._waiting_commands.add(command)

    async def _receive_command(self, subscriber: ValidatedSubscriber) -> WaitingCommand | None:
        """Receive one frame, and drop it if it can't be read.

        Args:
            subscriber: Socket of the order commands.

        Returns:
            The frame and what may go before it, or None for a dropped one.
        """
        try:
            topic_str, payload_bytes = await subscriber.recv_multipart()
            payload_str = payload_bytes.decode("utf-8")
        except ValueError as e:
            logger.error(f"Poison order frame dropped (already consumed): {e}")
            return None
        return self._waiting_command(topic_str, payload_str)

    def _waiting_command(self, topic: str, payload: str) -> WaitingCommand:
        """Describe a received frame as far as the order of work depends on it.

        Anything unclear keeps its place, and the handler reports what is wrong with it.
        A command for another wallet does nothing here, so an exit may pass it.

        Args:
            topic: Topic on which the frame arrived.
            payload: Decoded content of the frame.

        Returns:
            The frame and what may go before it.
        """
        try:
            message = parse_message(payload)
        except Exception:
            return WaitingCommand(topic, payload)
        if not isinstance(message, OrderRequestData | OrderCancelData | OrderReplaceData):
            return WaitingCommand(topic, payload, message)
        if not self._is_for_my_wallet(message):
            return WaitingCommand(topic, payload, message, passable=True)
        if isinstance(message, OrderCancelData):
            return WaitingCommand(
                topic,
                payload,
                message,
                passable=True,
                canceled_assets=frozenset(message.instrument.split("-")),
            )
        if isinstance(message, OrderRequestData) and may_only_reduce(
            self._live_halt_order(message, self._get_exchange_name())
        ):
            return WaitingCommand(
                topic, payload, message, exit_asset=native_base_asset(message.instrument)
            )
        return WaitingCommand(topic, payload, message)

    @staticmethod
    def _validate_command_invariants(
        msg: Any, exchange_name: OrderExchange, topic_instrument: str
    ) -> bool:
        """Validate topic/payload invariants for a command message.

        Args:
            msg: Parsed command message with exchange and instrument fields.
            exchange_name: Expected exchange from topic.
            topic_instrument: Expected instrument from topic.

        Returns:
            True if invariants hold, False otherwise.
        """
        if msg.exchange != exchange_name:
            logger.warning(
                f"Invariant violation: payload exchange '{msg.exchange}' "
                f"!= topic exchange '{exchange_name}'"
            )
            return False
        if msg.instrument != topic_instrument:
            logger.warning(
                f"Invariant violation: payload instrument '{msg.instrument}' "
                f"!= topic instrument '{topic_instrument}'"
            )
            return False
        return True

    async def _handle_submit_command(
        self, payload_str: str, exchange_name: OrderExchange, topic_instrument: str
    ) -> None:
        """Handle submit command from orders.commands.*.*.submit topic.

        Args:
            payload_str: JSON payload string.
            exchange_name: Expected exchange name from topic.
            topic_instrument: Instrument from topic for invariant check.
        """
        try:
            order_msg = parse_message(payload_str)
        except MessageParseError as e:
            logger.warning(f"[{exchange_name}] Invalid submit command payload: {e}")
            return
        if not isinstance(order_msg, OrderRequestData):
            logger.warning(f"Received non-order message on submit topic: {order_msg.type}")
            return
        if not self._is_for_my_wallet(order_msg):
            return
        if self._validate_command_invariants(order_msg, exchange_name, topic_instrument):
            await self._process_order(order_msg)

    async def _handle_cancel_command(
        self, payload_str: str, exchange_name: OrderExchange, topic_instrument: str
    ) -> None:
        """Handle cancel command from orders.commands.*.*.cancel topic.

        Args:
            payload_str: JSON payload string.
            exchange_name: Expected exchange name from topic.
            topic_instrument: Instrument from topic for invariant check.
        """
        try:
            cancel_msg = parse_message(payload_str)
        except MessageParseError as e:
            logger.warning(f"[{exchange_name}] Invalid cancel command payload: {e}")
            return
        if not isinstance(cancel_msg, OrderCancelData):
            logger.warning(f"Received non-cancel message on cancel topic: {cancel_msg.type}")
            return
        if not self._is_for_my_wallet(cancel_msg):
            return
        if self._validate_command_invariants(cancel_msg, exchange_name, topic_instrument):
            await self._process_cancel(cancel_msg)

    async def _handle_replace_command(
        self, payload_str: str, exchange_name: OrderExchange, topic_instrument: str
    ) -> None:
        """Handle replace command from orders.commands.*.*.replace topic.

        Args:
            payload_str: JSON payload string.
            exchange_name: Expected exchange name from topic.
            topic_instrument: Instrument from topic for invariant check.
        """
        try:
            replace_msg = parse_message(payload_str)
        except MessageParseError as e:
            logger.warning(f"[{exchange_name}] Invalid replace command payload: {e}")
            return
        if not isinstance(replace_msg, OrderReplaceData):
            logger.warning(f"Received non-replace message on replace topic: {replace_msg.type}")
            return
        if not self._is_for_my_wallet(replace_msg):
            return
        if self._validate_command_invariants(replace_msg, exchange_name, topic_instrument):
            await self._process_replace(replace_msg)

    def _delivery_identity(self, client_order_id: str) -> GuardKey | str:
        """Scope live delivery checks to the executor's own venue and wallet."""
        venue = self._get_exchange_name()
        if venue == ExchangeEnum.PAPER:
            return client_order_id
        return GuardKey(self.wallet_public_id, venue, client_order_id)

    async def _is_duplicate_submit(self, order: OrderRequestData) -> bool:
        """Detect a replayed submit command before it can touch the venue.

        The outbox can publish the same client_order_id twice: a
        coordinator crash between the ZMQ publish and the bulk
        CREATED→DISPATCHED commit replays the row on restart, and a
        failed bulk write leaves it re-fetchable on the very next 50ms
        tick. Venue-side cl_ord_id dedupe covers only OPEN orders while
        strategy orders are MARKET, so an unguarded replay double-places
        a real position.

        Checks, cheapest first:

        1. in-memory pending entry — same-process replays, including a
           parked-UNKNOWN entry whose ambiguous/fill-tracking state the
           submit path's unconditional overwrite would destroy;
        2. the unhealed-accept queue — accepted order whose pending
           entry a terminal fill already popped;
        3. durable venue-event evidence (``has_order_submit_evidence``)
           — fresh-process crash-replay where memory is empty but an
           accepted/fill/terminal/unknown row exists. The live dispatch
           guard separately blocks every previously rejected client ID,
           including a replay before the guard has been released. A replay
           whose evidence includes ``order_breaker_open`` does NOT drop
           silently: the breaker disposition is rerun idempotently —
           an executor crash between the evidence write and the
           REJECTED publish left the intent release incomplete, and the
           in-memory retry queue died with the process (#145 P2-5 §2d).

        A durable-check failure is FAIL-CLOSED: the command is dropped
        as if duplicate. Proceeding on a true duplicate irreversibly
        doubles a MARKET position; dropping a fresh command self-heals
        via the engine's in-flight timeout valve with a NEW id.

        Dropped duplicates publish NOTHING: the outbox transitions the
        row from its own publish success, never from executor events,
        and a synthetic REJECTED here would fabricate terminal state
        for a possibly-live order.

        Args:
            order: The incoming order request.

        Returns:
            True when the command must be dropped as a duplicate.
        """
        exchange_name = self._get_exchange_name()
        cid = order.client_order_id
        if cid in self.pending_orders:
            logger.warning(
                f"[{exchange_name}] Duplicate submit {cid} dropped: already pending "
                f"in this executor (replayed dispatch)"
            )
            return True
        if cid in self._unhealed_accept_events:
            logger.warning(
                f"[{exchange_name}] Duplicate submit {cid} dropped: accepted order "
                f"awaiting durable-event heal"
            )
            return True
        if isinstance(self.repository, SQLAlchemyRepository):
            try:
                identity = self._delivery_identity(cid)
                if await self.repository.has_order_submit_evidence(identity):
                    evidence = await self._replayed_submit_evidence(order, self.repository)
                    if evidence == {"order_breaker_open"}:
                        logger.warning(
                            f"[{exchange_name}] Replayed submit {cid} carries "
                            f"breaker-open evidence — rerunning the terminal "
                            f"disposition instead of a silent drop (an executor "
                            f"crash mid-disposition would otherwise strand the "
                            f"engine's intent until its timeout valve)"
                        )
                        await self._handle_breaker_open_submit(order)
                        return True
                    if evidence == {_INTERLOCK_BLOCKED_EVENT_TYPE}:
                        logger.warning(
                            f"[{exchange_name}] Replayed submit {cid} carries "
                            f"interlock-blocked evidence — rerunning the terminal "
                            f"disposition instead of a silent drop (an executor "
                            f"crash mid-disposition would otherwise strand the "
                            f"engine's intent)"
                        )
                        await self._replay_interlock_refusal(order, self.repository)
                        return True
                    logger.warning(
                        f"[{exchange_name}] Duplicate submit {cid} dropped: durable "
                        f"venue-event evidence exists (crash-replayed dispatch)"
                    )
                    return True
            except Exception as e:
                logger.error(
                    f"[{exchange_name}] Duplicate-evidence check failed for {cid}: {e} "
                    f"— FAIL-CLOSED, dropping the command (a true duplicate would "
                    f"double a MARKET position; a fresh command re-emits via the "
                    f"engine timeout valve)"
                )
                return True
        return False

    async def _replayed_submit_evidence(
        self, order: OrderRequestData, repository: SQLAlchemyRepository
    ) -> frozenset[str]:
        """Only matching live intent and scoped evidence may resume a terminal disposition.

        The first probe uses the wallet and venue. Recheck the command,
        request terms and disposition under lock before replaying a refusal.
        """
        if self._get_exchange_name() == ExchangeEnum.PAPER:
            for kind in ("order_breaker_open", _INTERLOCK_BLOCKED_EVENT_TYPE):
                if await repository.has_venue_event(order.client_order_id, kind):
                    return frozenset({kind})
        else:
            try:
                await self._require_dispatch_guard(order)
            except DispatchAlreadyDeliveredError as delivered:
                if delivered.kinds in ({"order_breaker_open"}, {_INTERLOCK_BLOCKED_EVENT_TYPE}):
                    await self._require_consistent_command_material(order)
                return delivered.kinds
        return frozenset()

    async def _reject_if_stale(
        self, order: OrderRequestData, *, pending: PendingOrderState | None = None
    ) -> bool:
        """Reject a command older than the dispatch TTL before any venue call.

        The executor's half of the staleness control: the order-flow
        socket buffers an outage backlog unbounded (HWM=0),
        so frames can arrive long after the outbox published them. The
        age anchor is ``signaled_at`` — the command row's creation time
        forwarded by the outbox publish — because the frame
        ``timestamp`` is re-stamped at every publish. Runs AFTER the
        duplicate guard on purpose: a stale REPLAY of an accepted order
        must drop silently as a duplicate, never reject — a synthetic
        REJECTED for a live order is exactly the false-reject
        fabrication the UNKNOWN state exists to prevent. Frames
        without ``signaled_at`` (legacy/direct paths) and a disabled
        TTL skip the gate.

        The rejection is VENUE-TRUTH-BACKED: before rejecting, a single
        bounded client-id lookup runs. A found order is ADOPTED (it is
        a replay of a submit that actually placed — e.g. the
        crash-window replay whose ``order_submit_unknown`` durable
        write also failed, leaving no evidence for the duplicate
        guard); a venue that cannot answer (lookup unsupported,
        unreachable, paper) makes the frame DROP silently — rejecting
        on no evidence could fabricate a terminal state for a live
        order, while dropping leaves the row DISPATCHED for the
        reconciler's stale WARN and the engine's timeout valve. Only
        an AUTHORITATIVE absence rejects. For an order that has only just
        become stale it isn't authoritative yet, see :meth:`_find_stale_order`.

        REJECTED (not the expired suffix) is deliberate: the trader's
        OrderData handler clears engine intent only on ``rejected``;
        the ``expired`` suffix rides the cancel/replace OrderEventData
        channel. A later live attempt needs a new client order ID.
        An expired protective child records a pre-submit refusal under the
        wallet send fence so its plan can reconsider the close with a new
        command, including after a restart.

        Args:
            order: The incoming order request.
            pending: The original pending state when rechecking a held frame.

        Returns:
            True when the command was consumed here (rejected, adopted,
            or dropped); False when it should proceed to submit.
        """
        ttl = self._resolve_dispatch_ttl()
        if ttl <= 0 or order.signaled_at is None:
            return False
        age_s = (datetime.now(UTC) - order.signaled_at).total_seconds()
        if age_s <= ttl:
            return False
        exchange_name = self._get_exchange_name()
        if self.exchange_client is None:
            logger.warning(
                f"[{exchange_name}] STALE command {order.client_order_id} dropped "
                f"(age {age_s:.1f}s > TTL {ttl:.1f}s; no venue client to verify absence)"
            )
            return True
        try:
            snapshot = await self._find_stale_order(self.exchange_client, order, age_s - ttl)
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] STALE command {order.client_order_id} dropped "
                f"(age {age_s:.1f}s > TTL {ttl:.1f}s; venue absence unverifiable: {e}) "
                f"— rejecting without venue truth could fabricate a terminal state"
            )
            return True
        if pending is not None and not self._owns_deferred_reduction(pending):
            return True
        if snapshot is not None:
            logger.warning(
                f"[{exchange_name}] STALE frame {order.client_order_id} is a replay of "
                f"a PLACED order ({snapshot.id}, status={snapshot.status}) — adopting "
                f"instead of rejecting"
            )
            pending = PendingOrderState(request=order)
            self.pending_orders[order.client_order_id] = pending
            if not await self._adopt_found_order(order, pending, snapshot):
                self.pending_orders.pop(order.client_order_id, None)
            return True
        if await self._disposition_stale_protective_child(order, pending=pending):
            return True
        logger.warning(
            f"[{exchange_name}] Rejecting STALE command {order.client_order_id}: "
            f"age {age_s:.1f}s exceeds dispatch TTL {ttl:.1f}s and the venue verified "
            f"absence — an outage-backlog MARKET order must not fire into a moved market"
        )
        if not await self._publish_order_status(order, OrderEventEnum.REJECTED):
            logger.warning(
                f"[{exchange_name}] REJECTED publish failed for STALE "
                f"{order.client_order_id} — NOT recording order_rejected (a terminal "
                f"row before a confirmed publish would exempt the command from the "
                f"dispatched-verification sweep while the engine guard stays held); "
                f"the frame is consumed and the sweep retries the release durably"
            )
            return True
        await self._record_venue_event(
            {
                "event_type": "order_rejected",
                "exchange_name": exchange_name,
                "instrument": order.instrument,
                "client_order_id": order.client_order_id,
                "side": order.side,
                "error": f"stale command: age {age_s:.1f}s exceeds dispatch TTL {ttl:.1f}s",
                "strategy_tag": order.strategy_tag,
            }
        )
        return True

    async def _find_stale_order(
        self, exchange_client: ExchangeClientBase, order: OrderRequestData, late_s: float
    ) -> ExchangeOrderSnapshot | None:
        """Look up a stale order, and trust its absence only when no send can be under way.

        The process before this one may have sent the order and stopped before
        it could store that the answer got lost. It sent nothing older than the
        dispatch TTL, so the order's age tells how long the venue may still
        accept it. One lookup is counted on top, because the TTL is checked
        shortly before the send. A younger order stays dispatched, and the
        sweep of the reconciliation decides after two later lookups. An older
        one is settled here, also after a long outage.

        Args:
            exchange_client: Venue client to ask.
            order: The stale order.
            late_s: Seconds since the order passed the dispatch TTL.

        Returns:
            The venue's order, or None when the venue proves that it has none.

        Raises:
            RuntimeError: If the venue doesn't know the order but may still accept it.
        """
        async with asyncio.timeout(_AMBIGUOUS_VERIFY_TIMEOUT_S):
            snapshot = await exchange_client.find_order_by_client_id(
                order.client_order_id, order.instrument
            )
        acceptable_s = self._late_acceptance_s(order)
        if (
            snapshot is None
            and acceptable_s > 0
            and late_s < (acceptable_s + _AMBIGUOUS_VERIFY_TIMEOUT_S)
        ):
            raise RuntimeError("the venue may still accept an order sent before a restart")
        return snapshot

    def _resolve_dispatch_ttl(self) -> float:
        """Return the dispatch TTL from settings, tolerating test doubles.

        Test fixtures replace ``self.settings`` with plain mocks whose
        attributes are not floats; treating anything unparseable as
        disabled keeps the gate strictly opt-in.

        Returns:
            TTL seconds, or 0.0 when unset/unparseable (gate disabled).
        """
        try:
            return float(self.settings.trade_command_dispatch_ttl_s)
        except AttributeError, TypeError, ValueError:
            return 0.0

    async def _reject_if_replay_origin(self, order: OrderRequestData) -> bool:
        """Reject a replay-origin market command before any venue call.

        PnL Phase 1 S4 (incident 2026-07-10 #3): a strategy fed
        REPLAYED historical frames drives the live engine into real
        market commands — without this gate they fill a live (paper)
        account at historical prices. The frame's ``origin`` is
        stamped by the replaying publisher, carried immutably through
        SignalData → the durable command row → the outbox rebuild, so
        the gate re-fires DETERMINISTICALLY on every replay of the
        same command (no interlock-style disposition machinery
        needed). Runs AFTER the duplicate guard (a replayed frame of
        an already-accepted order must drop as a duplicate, never
        fabricate a REJECTED) and BEFORE the stale gate (replay origin
        is a harder verdict than age).

        Publish-first like the stale reject: a durable
        ``order_rejected`` row before a confirmed publish would exempt
        the command from the dispatched-verification sweep while the
        engine guard stays held.

        Args:
            order: The incoming order request.

        Returns:
            True when the command was consumed here (rejected);
            False when it should proceed.
        """
        if order.origin != "replay":
            return False
        exchange_name = self._get_exchange_name()
        window = f"window=[{order.replay_window_start} .. {order.replay_window_end}]"
        logger.warning(
            f"[{exchange_name}] Rejecting REPLAY-ORIGIN command "
            f"{order.client_order_id} ({window}) — replayed historical frames "
            f"must never trade against a live account"
        )
        if not await self._publish_order_status(
            order, OrderEventEnum.REJECTED, reason="replay_origin"
        ):
            logger.warning(
                f"[{exchange_name}] REJECTED publish failed for REPLAY-ORIGIN "
                f"{order.client_order_id} — NOT recording order_rejected; the "
                f"frame is consumed and the sweep retries the release durably"
            )
            return True
        await self._record_venue_event(
            {
                "event_type": "order_rejected",
                "exchange_name": exchange_name,
                "instrument": order.instrument,
                "client_order_id": order.client_order_id,
                "side": order.side,
                "error": f"replay-origin command rejected pre-venue ({window})",
                "strategy_tag": order.strategy_tag,
            }
        )
        return True

    async def _refuse_before_live_submit(self, order: OrderRequestData) -> bool:
        """Hold or reject a command before any venue submit.

        Args:
            order: Order request that has not yet been sent.

        Returns:
            True when the command must not be sent.
        """
        exchange_name = self._get_exchange_name()
        if await self._hold_duplicate_or_inconsistent_submit(order):
            return True
        if await self._reject_if_replay_origin(order):
            return True
        if await self._reject_if_stale(order):
            return True
        if not is_tradeable(order.instrument, exchange_name):
            logger.warning(
                f"[{exchange_name}] Rejecting order {order.client_order_id}: "
                f"instrument {order.instrument} not tradeable"
            )
            self._forget_pending_order(order.client_order_id)
            if await self._publish_order_status(order, OrderEventEnum.REJECTED):
                await self._record_venue_event(
                    {
                        "event_type": "order_rejected",
                        "exchange_name": exchange_name,
                        "instrument": order.instrument,
                        "client_order_id": order.client_order_id,
                        "side": order.side,
                        "error": f"instrument {order.instrument} not tradeable",
                        "strategy_tag": order.strategy_tag,
                    }
                )
            return True
        return await self._interlock_before_first_submit(order, exchange_name)

    async def _interlock_before_first_submit(
        self, order: OrderRequestData, exchange_name: str
    ) -> bool:
        """Check live mode on a first submit, tracking possible reductions first.

        Tracking a possible reduction before the fresh mode read yields lets a
        transient mode-read failure schedule the same bounded retry as later
        checks while keeping duplicate dispatch and concurrent adoption safe.

        Args:
            order: Order request that passed earlier pre-submit checks.
            exchange_name: Actual executor venue.

        Returns:
            True when the submit is blocked, deferred, or superseded.
        """
        pending: PendingOrderState | None = None
        if exchange_name != ExchangeEnum.PAPER and may_only_reduce(
            self._live_halt_order(order, exchange_name)
        ):
            client_id = order.client_order_id
            if client_id in self.pending_orders or client_id in self._unhealed_accept_events:
                return True
            pending = PendingOrderState(request=order)
            self.pending_orders[client_id] = pending
        try:
            interlocked = await self._is_live_trading_interlocked(order, exchange_name, pending)
        except BaseException:
            self._clear_unscheduled_reduction(pending)
            raise
        if interlocked:
            self._clear_unscheduled_reduction(pending)
        return interlocked

    def _clear_unscheduled_reduction(self, pending: PendingOrderState | None) -> None:
        """Drop a first-submit reduction entry that was neither deferred nor adopted.

        Args:
            pending: Pending state created before the first live-mode read, if any.
        """
        if (
            pending is not None
            and pending.live_halt_deferrals == 0
            and self._owns_deferred_reduction(pending)
        ):
            self._forget_pending_order(pending.request.client_order_id)

    async def _require_final_live_notional(
        self, order: OrderRequestData, exchange_name: str
    ) -> PendingCapExemption | None:
        """Reprice the executable terms and recheck attribution before live placement.

        A check that runs out of time is no final answer for an order that can
        only reduce. It gets the retryable code, so the order is held and the
        whole check repeats. Every other failure keeps the cap's refusal.
        """
        if exchange_name == ExchangeEnum.PAPER:
            return None
        try:
            async with asyncio.timeout(_LIVE_TRADING_MODE_READ_TIMEOUT_S):
                repository = self._require_repository()
                now = datetime.now(UTC)
                await self._require_current_submit_caps(repository, order, now)
                instrument_id = await repository.get_instrument_public_id_by_symbol(
                    order.instrument, exchange_name, now
                )
                halt_order = self._live_halt_order(order, exchange_name)
                exempted = await require_live_notional_or_reduction(
                    repository,
                    LiveOrderTerms(
                        exchange_name,
                        instrument_id,
                        order.order_type,
                        order.quantity,
                        order.price,
                        order.side,
                    ),
                    halt_order,
                    defer_audit=True,
                )
                if isinstance(exempted, str):
                    return PendingCapExemption(
                        order=halt_order,
                        caps=(exempted,),
                        user_public_id=order.user_public_id,
                    )
                return None
        except LiveSubmitRefusalError:
            raise
        except Exception as exc:
            logger.warning(
                "Cannot prove live notional for {}: {} {}",
                order.client_order_id,
                type(exc).__name__,
                exc,
            )
            if isinstance(exc, TimeoutError) and may_only_reduce(
                self._live_halt_order(order, exchange_name)
            ):
                raise LiveSubmitRefusalError(LIVE_CAP_REDUCTION_UNPROVEN) from exc
            raise LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED) from exc

    async def _require_live_halt_clear(self, order: OrderRequestData, exchange_name: str) -> None:
        """Refuse a live submit the durable halt latch does not admit, right before the venue.

        This is the last check every live path passes, so a latch set after
        admission still stops the order. Only an order that strictly reduces
        the wallet's live position passes a set latch, and a missing
        repository or unreadable latch refuses it.
        """
        if exchange_name == ExchangeEnum.PAPER:
            return
        repository = self.repository
        if repository is None:
            raise LiveSubmitRefusalError(LIVE_HALT_STATE_UNAVAILABLE)
        await require_live_halt_admission(
            repository,
            self._live_halt_order(order, exchange_name),
        )

    def _live_halt_order(self, order: OrderRequestData, exchange_name: str) -> LiveHaltOrder:
        """Describe an order to the latch exactly as it will be sent."""
        return LiveHaltOrder(
            exchange=exchange_name,
            wallet_public_id=self.wallet_public_id,
            side=order.side,
            quantity=order.quantity,
            native_instrument=order.instrument,
            client_order_id=order.client_order_id,
            leverage=order.leverage,
            reduce_only=order.reduce_only,
        )

    def _defer_possible_reduction(self, order: OrderRequestData, reason: str) -> bool:
        """Hold a possible reduction whose refusal can clear by itself.

        An unreadable latch, an account that couldn't be read, or a reduction
        that is not provable yet, is no final answer for an order that can only
        reduce. The order keeps its pending entry, so a replayed dispatch stays
        a duplicate, and a task repeats the whole check shortly. The dispatch
        TTL and ``_LIVE_HALT_MAX_DEFERRALS`` bound the wait. If the executor
        stops first, the command stays dispatched without venue evidence and
        startup verification owns it. Nothing reaches the venue meanwhile, and
        a wallet send claim that was stored after all stops the next attempt.

        Args:
            order: Order that was refused before any send.
            reason: Stable refusal code.

        Returns:
            True when the order is held, False when the refusal is final.
        """
        pending = self.pending_orders.get(order.client_order_id)
        if (
            reason not in _REDUCTION_RETRYABLE_CODES
            or pending is None
            or pending.live_halt_deferrals >= _LIVE_HALT_MAX_DEFERRALS
            or not may_only_reduce(self._live_halt_order(order, self._get_exchange_name()))
        ):
            return False
        pending.live_halt_deferrals += 1
        pending.held_because = reason
        task = asyncio.create_task(self._retry_deferred_reduction(order, pending))
        self._live_halt_retry_tasks.add(task)
        task.add_done_callback(self._live_halt_retry_tasks.discard)
        logger.warning(
            f"[{self._get_exchange_name()}] Holding possible reduction "
            f"{order.client_order_id}: {reason}"
        )
        return True

    async def _sendable_reduction_command(self, client_id: str) -> TradeCommandRow | None:
        """Find the unacknowledged command still awaiting its first submit."""
        try:
            async with asyncio.timeout(_LIVE_TRADING_MODE_READ_TIMEOUT_S):
                command = (
                    await self._require_repository().get_active_create_command_by_client_order_id(
                        client_id, self._get_exchange_name()
                    )
                )
            if command is None or command["exchange_order_id"]:
                return None
            if command["status"] in (
                TradeCommandStatusEnum.CREATED.value,
                TradeCommandStatusEnum.DISPATCHED.value,
                TradeCommandStatusEnum.DIRECT_DISPATCHED.value,
            ):
                return command
        except Exception as exc:
            logger.warning("Cannot verify deferred reduction {}: {}", client_id, type(exc).__name__)
        return None

    def _owns_deferred_reduction(self, pending: PendingOrderState) -> bool:
        """Check that the deferred frame has not been adopted or parked elsewhere."""
        return (
            self.pending_orders.get(pending.request.client_order_id) is pending
            and pending.exchange_order_id is None
            and not pending.submit_ambiguous
            and not pending.interlock_blocked_pending
        )

    async def _owns_sendable_reduction(self, client_id: str, pending: PendingOrderState) -> bool:
        """Retire a stale command only while its original retry still owns the frame."""
        command = await self._sendable_reduction_command(client_id)
        if not self._owns_deferred_reduction(pending):
            return False
        if command is None:
            self._forget_pending_order(client_id)
        return command is not None

    async def _disposition_stale_protective_child(
        self,
        order: OrderRequestData,
        *,
        pending: PendingOrderState | None = None,
        command: TradeCommandRow | None = None,
    ) -> bool:
        """Retire an expired protective frame after authoritative venue absence.

        The wallet send fence settles whether the exact reserved child can be
        retired. Uncertain proofs leave that decision to later reconciliation.

        Args:
            order: Expired request to dispose without sending it.
            pending: The pending state owned by a held frame, if any.
            command: The known durable command when called by the absence sweep.

        Returns:
            False for orders that should use the ordinary stale disposition.
        """
        exchange_name = self._get_exchange_name()
        if (
            exchange_name != ExchangeEnum.KRAKEN
            or order.mode != ExecutionModeEnum.LIVE
            or not order.reduce_only
            or order.strategy_id not in PROTECTIVE_PLAN_TYPES
            or order.origin != "live"
        ):
            return False
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return True
        client_id = order.client_order_id
        if command is None:
            command = await self._sendable_reduction_command(client_id)
        if command is None:
            return True
        if not command.get("plan_public_id"):
            return False
        if self.pending_orders.get(client_id) is not pending or (
            pending is not None and not self._owns_deferred_reduction(pending)
        ):
            return True
        event = self._venue_event_row(
            {
                "event_type": _INTERLOCK_BLOCKED_EVENT_TYPE,
                "exchange_name": exchange_name,
                "instrument": order.instrument,
                "client_order_id": client_id,
                "side": order.side,
                "status": TradeCommandStatusEnum.FAILED.value,
                "error": PROTECTIVE_DISPATCH_EXPIRED,
                "strategy_tag": order.strategy_tag,
            }
        )
        assert event is not None
        try:
            async with asyncio.timeout(_LIVE_TRADING_MODE_READ_TIMEOUT_S):
                retired = await retire_expired_protective_child(repository, command, event)
        except Exception as exc:
            logger.warning(
                "Cannot retire expired protective child {}: {}", client_id, type(exc).__name__
            )
            return True
        if retired and (
            client_id not in self.pending_orders
            or (pending is not None and self._owns_deferred_reduction(pending))
        ):
            await self._handle_interlock_blocked_submit(order, PROTECTIVE_DISPATCH_EXPIRED)
        return True

    async def _retry_deferred_reduction(
        self, order: OrderRequestData, pending: PendingOrderState
    ) -> None:
        """Retry only our own held frame and preserve any replacement from adoption."""
        await asyncio.sleep(_LIVE_HALT_RETRY_DELAY_S)
        client_id = order.client_order_id
        if not await self._owns_sendable_reduction(client_id, pending):
            return
        if await self._reject_if_stale(order, pending=pending):
            if self._owns_deferred_reduction(pending):
                self._forget_pending_order(client_id)
            return
        if await self._is_live_trading_interlocked(order, self._get_exchange_name(), pending):
            return
        if await self._owns_sendable_reduction(client_id, pending):
            await self._submit_checked_order(order)

    async def _enforce_live_halt_at_venue(self, client: ExchangeClientBase) -> None:
        """Cancel venue orders a set halt does not admit, without stopping reconciliation."""
        exchange_name = self._get_exchange_name()
        if exchange_name == ExchangeEnum.PAPER or not isinstance(
            self.repository, SQLAlchemyRepository
        ):
            return
        guard = LiveHaltVenueGuard(
            self.repository, client, exchange_name, self.wallet_public_id, self._tracker
        )
        try:
            await guard.enforce()
        except Exception as exc:
            logger.error(
                f"[{exchange_name}] Live halt could not check the venue's open orders: {exc!r}"
            )

    async def _require_current_submit_caps(
        self, repository: Repository, order: OrderRequestData, now: datetime
    ) -> None:
        """Require current caps for the durable author, including legacy plan children."""
        user_id = order.user_public_id
        if user_id is None:
            command = await repository.get_active_create_command_by_client_order_id(
                order.client_order_id, self._get_exchange_name()
            )
            if command is None:
                raise TradeCommandMaterialUnavailableError(None, "durable_create_command_missing")
            plan_id = command.get("plan_public_id")
            if plan_id:
                plan = await repository.get_execution_plan(plan_id, as_of=now)
                if plan is None:
                    raise LiveSubmitRefusalError(LIVE_CAPS_ROW_REQUIRED)
                user_id = plan.get("created_by_user_id")
            if user_id is None and command.get("source_surface") in {"rest", "mcp"}:
                raise LiveSubmitRefusalError(LIVE_CAPS_ROW_REQUIRED)
        if user_id is not None:
            require_live_submit_caps(await repository.get_user_trading_caps(user_id))

    async def _replay_interlock_refusal(
        self, order: OrderRequestData, repository: SQLAlchemyRepository
    ) -> None:
        """Retry the terminal CAS with the previously persisted live submit reason."""
        events = await repository.get_order_lifecycle_events([order.client_order_id])
        for event in events:
            reason = event["error"]
            if (
                event["event_type"] == _INTERLOCK_BLOCKED_EVENT_TYPE
                and reason is not None
                and reason in _INTERLOCK_REFUSAL_ERROR_CODES
                and event["mode"] == order.mode
                and event["exchange"] == self._get_exchange_name()
                and canonical_wallet(event.get("wallet_public_id") or "")
                == canonical_wallet(self.wallet_public_id)
            ):
                await self._handle_interlock_blocked_submit(order, reason)
                return
        await self._handle_interlock_blocked_submit(order, _INTERLOCK_REASON_MODE_UNAVAILABLE)

    async def _process_order(self, order: OrderRequestData) -> None:
        """Submit an order to the exchange and handle the response.

        Order correlation uses two-level mapping:
        - pending_orders: keyed by client_order_id (always present, unique)
        - client_by_exchange: maps exchange_order_id -> client_order_id (after ACK)

        Publishes order events to orders.events.{exchange}.{instrument}.{event}:
        - submitted: Executor accepted command, sending to exchange
        - accepted: Exchange ACK returned order_id (sync REST response)
        - rejected: Exchange DEFINITIVELY rejected the order or
          validation failed before any send
        - unknown: Submit outcome ambiguous (order may exist on the
          venue) — pending entry parked, engine holds in-flight
        - executed: Order executed (see _execution_handler for WebSocket fills)

        Note: 'accepted' is published when the exchange REST API returns an order_id,
        confirming the order was received and queued. This is a synchronous response.
        Actual fills come asynchronously via WebSocket execution updates.
        Acceptance finalization runs outside the submit try/except in
        ``_finalize_accepted_submit`` so a DB blip on a live order can
        never publish REJECTED.

        Args:
            order: Order request data containing order details.
        """
        if await self._refuse_before_live_submit(order):
            return
        self.pending_orders.setdefault(order.client_order_id, PendingOrderState(request=order))
        await self._submit_checked_order(order)

    async def _submit_checked_order(self, order: OrderRequestData) -> None:
        """Submit a tracked order that passed the pre-submit checks.

        Args:
            order: Order request with a pending entry.
        """
        exchange_name = self._get_exchange_name()
        try:
            await self._publish_order_status(order, OrderEventEnum.SUBMITTED)
            exchange_order_id = await self._execute_live_order(order)
        except (LiveSubmitRefusalError, OrderNotionalWireBoundError) as exc:
            if not self._defer_possible_reduction(order, exc.refusal_reason):
                await self._handle_submit_refusal(order, exc)
            return
        except (
            TradeCommandMaterialUnavailableError,
            DispatchGuardUnavailableError,
            DispatchRejectedError,
        ) as exc:
            self._forget_pending_order(order.client_order_id)
            logger.critical(
                "[{}] CREATE {} held at dispatch: {}. No terminal inferred.",
                exchange_name,
                order.client_order_id,
                exc,
            )
            return
        except OneshotCredentialRotationError as exc:
            self._forget_pending_order(order.client_order_id)
            logger.critical(
                "[{}] CREATE refused because the loaded credential no longer matches "
                "the one-shot journal: {}. No venue order is sent.",
                exchange_name,
                exc,
            )
            await self._record_refusal_before_send(order, f"credential rotation: {exc}")
            return
        except AmbiguousOrderSubmitError as e:
            await self._handle_ambiguous_submit(order, e)
            return
        except CircuitBreakerOpenError:
            await self._handle_breaker_open_submit(order)
            return
        except Exception as e:
            logger.error(f"[{exchange_name}] Error processing order {order.client_order_id}: {e}")
            self._forget_pending_order(order.client_order_id)
            published = await self._publish_order_status(
                order, OrderEventEnum.REJECTED, reason=self._public_rejection_reason(e)
            )
            if not published and isinstance(e, OrderLimitPriceUnconfirmedError):
                return
            await self._record_venue_event(
                {
                    "event_type": "order_rejected",
                    "exchange_name": exchange_name,
                    "instrument": order.instrument,
                    "client_order_id": order.client_order_id,
                    "side": order.side,
                    "error": str(e),
                    "strategy_tag": order.strategy_tag,
                }
            )
            return
        await self._finalize_accepted_submit(order, exchange_order_id)

    @staticmethod
    def _public_rejection_reason(error: Exception) -> str | None:
        """Return fixed public rejection text for safe client-facing refusals.

        Arbitrary exception messages stay out of ZMQ order events and push
        notifications so internal details never leak; only explicitly public
        refusal exceptions forward their fixed text into ``OrderData.reason``.

        Args:
            error: Exception caught while submitting an order.

        Returns:
            Fixed public refusal text, or ``None`` for non-public exceptions.
        """
        if isinstance(error, PaperStopOrderUnsupportedError):
            return error.public_reason
        return None

    async def _handle_breaker_open_submit(self, order: OrderRequestData) -> None:
        """Give a breaker-open submit its distinct, redispatch-safe disposition.

        An open breaker establishes that the order was never sent. A
        delayed redispatch after the breaker closes could place an order
        the engine no longer tracks. The sequence is therefore (#145 §2d):
        durable ``order_breaker_open`` event (IS submit evidence — the
        dup guard drops any in-flight redispatch), CAS the command row
        to FAILED (a terminal row can never be re-fetched by the
        outbox), and ONLY THEN publish REJECTED with the
        ``circuit_breaker_open`` reason so the engine releases intent.
        Any step failing parks the entry with ``breaker_open_pending``
        — intent stays held and the recon loop reruns the sequence.

        Args:
            order: The order request refused by the open breaker.
        """
        exchange_name = self._get_exchange_name()
        logger.warning(
            f"[{exchange_name}] Order {order.client_order_id} refused locally: venue "
            f"circuit breaker OPEN — distinct breaker disposition (no venue rejection "
            f"fabricated)"
        )
        if await self._complete_breaker_open_disposition(order):
            return
        pending = self.pending_orders.get(order.client_order_id)
        if pending is None:
            pending = PendingOrderState(request=order)
            self.pending_orders[order.client_order_id] = pending
        pending.breaker_open_pending = True
        logger.warning(
            f"[{exchange_name}] breaker-open disposition incomplete for "
            f"{order.client_order_id} — entry parked, recon retries (engine intent "
            f"stays held until the durable terminal lands)"
        )

    async def _complete_breaker_open_disposition(self, order: OrderRequestData) -> bool:
        """Run the breaker-open sequence: record, CAS FAILED, publish REJECTED.

        Idempotent for retries: the durable event write is probe-guarded,
        the lifecycle CAS tolerates an already-FAILED row, and the
        REJECTED publish is engine-idempotent. The pending entry is
        popped only on full success.

        Args:
            order: The breaker-refused order request.

        Returns:
            True when the full sequence completed.
        """
        exchange_name = self._get_exchange_name()
        cid = order.client_order_id
        try:
            already_recorded = isinstance(
                self.repository, SQLAlchemyRepository
            ) and await self.repository.has_venue_event(
                self._delivery_identity(cid), "order_breaker_open"
            )
            if not already_recorded:
                await self._record_venue_event(
                    {
                        "event_type": "order_breaker_open",
                        "exchange_name": exchange_name,
                        "instrument": order.instrument,
                        "client_order_id": cid,
                        "side": order.side,
                        "status": TradeCommandStatusEnum.FAILED.value,
                        "error": "circuit_breaker_open",
                        "strategy_tag": order.strategy_tag,
                    }
                )
        except Exception:
            logger.warning(
                f"[{exchange_name}] order_breaker_open event write failed for {cid} — "
                f"retrying via recon"
            )
            return False
        if not await self._fail_command_for_breaker(order):
            return False
        if not await self._publish_order_status(
            order, OrderEventEnum.REJECTED, reason="circuit_breaker_open"
        ):
            logger.warning(
                f"[{exchange_name}] REJECTED publish failed for breaker-open {cid} — "
                f"retrying via recon (intent must not silently stay held)"
            )
            return False
        self._forget_pending_order(cid)
        return True

    async def _fail_command_for_breaker(self, order: OrderRequestData) -> bool:
        """CAS the breaker-refused command row to FAILED.

        Resolves the durable row through the STRICT cid lookup first —
        ``TradeCommand.public_id`` is generated independently of the
        client order id, so a cid-keyed CAS would silently miss. Then
        tries the statuses a breaker-refused command can legally be in
        (``dispatched``, ``direct_dispatched``, ``created``); a row that
        is ALREADY terminal counts as done (an earlier attempt or the
        lifecycle fold landed it), and NO row at all means there is no
        durable command to terminalize (manual/paper flows). A DB error
        fails the sequence —
        publishing REJECTED before the durable terminal would let a
        still-CREATED row redispatch after the engine released intent.

        Args:
            order: The breaker-refused order request.

        Returns:
            True when the row is verifiably terminal (or no SQL
            repository is wired — paper/test mode has no outbox).
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return True
        now = datetime.now(UTC)
        try:
            cmd = await self.repository.get_active_create_command_by_client_order_id(
                order.client_order_id, self._get_exchange_name()
            )
            if cmd is None:
                return True
            if cmd["status"] in _COMMAND_TERMINAL_STATUSES:
                return True
            for expected in (
                TradeCommandStatusEnum.DISPATCHED.value,
                TradeCommandStatusEnum.DIRECT_DISPATCHED.value,
                TradeCommandStatusEnum.CREATED.value,
            ):
                if await self.repository.advance_trade_command_lifecycle(
                    public_id=cmd["public_id"],
                    expected_status=expected,
                    new_status=TradeCommandStatusEnum.FAILED.value,
                    bus_time=now,
                    session_id=cmd["session_id"],
                    sequence_id=cmd["sequence_id"],
                    terminal_at=now,
                    last_error="circuit_breaker_open",
                ):
                    return True
            current = await self.repository.get_current_trade_command_status(cmd["public_id"])
        except Exception as e:
            logger.warning(
                f"[{self._get_exchange_name()}] breaker-open FAILED CAS errored for "
                f"{order.client_order_id}: {e}"
            )
            return False
        if current is None or current in _COMMAND_TERMINAL_STATUSES:
            return True
        logger.warning(
            f"[{self._get_exchange_name()}] breaker-open CAS lost for "
            f"{order.client_order_id} (row at {current}) — retrying via recon"
        )
        return False

    async def _retry_breaker_open(self, client_order_id: str) -> None:
        """Rerun one parked breaker-open disposition from the recon loop.

        Args:
            client_order_id: Key into ``pending_orders``.
        """
        pending = self.pending_orders.get(client_order_id)
        if pending is None or not pending.breaker_open_pending:
            return
        if await self._complete_breaker_open_disposition(pending.request):
            logger.info(
                f"[{self._get_exchange_name()}] Recon healed the breaker-open "
                f"disposition for {client_order_id}"
            )

    async def _read_live_trading_mode(self) -> str:
        """Fresh-read ``live_trading_mode`` for the interlock, fail-closed.

        Reads the setting directly from the database (never the
        ZMQ-refreshed cache — a lost broadcast would leave a kill-switch
        stale) under a hard timeout so a wedged database cannot starve
        the serialized handler. A genuine operator value passes through
        as-is. Every FAILURE mode — no settings service, timeout,
        query/decrypt error, a duplicate active row, a missing row, or a
        value that is not exactly one of the three accepted strings —
        collapses to :data:`_LIVE_TRADING_UNAVAILABLE`, a blocking
        sentinel distinct from a deliberate ``halted`` so the caller can
        report the incident honestly. The result is one of the three
        valid modes or the sentinel; never an arbitrary stored string.

        Returns:
            ``halted``, ``reduce_only``, ``enabled``, or
            :data:`_LIVE_TRADING_UNAVAILABLE`.
        """
        if self._settings_service is None:
            logger.error(
                f"[{self._get_exchange_name()}] live_trading_mode unreadable: no "
                f"settings service wired — failing closed to blocked"
            )
            return _LIVE_TRADING_UNAVAILABLE
        try:
            async with asyncio.timeout(_LIVE_TRADING_MODE_READ_TIMEOUT_S):
                raw = await self._settings_service.get_setting_fresh(_LIVE_TRADING_MODE_KEY)
        except Exception as exc:
            logger.error(
                f"[{self._get_exchange_name()}] live_trading_mode fresh read failed "
                f"({type(exc).__name__}) — failing closed to blocked"
            )
            return _LIVE_TRADING_UNAVAILABLE
        if raw in (_LIVE_TRADING_HALTED, _LIVE_TRADING_REDUCE_ONLY, _LIVE_TRADING_ENABLED):
            return raw
        logger.error(
            f"[{self._get_exchange_name()}] live_trading_mode is missing or invalid "
            f"({raw!r}) — failing closed to blocked"
        )
        return _LIVE_TRADING_UNAVAILABLE

    async def _is_live_trading_interlocked(
        self, order: OrderRequestData, exchange_name: str, pending: PendingOrderState | None = None
    ) -> bool:
        """Gate a submit on the durable live-trading interlock.

        Paper venues are simulated and ALWAYS pass — the discriminator
        is the executor's venue (never the caller-supplied ``order.mode``,
        which a client could forge); halting paper would kill the
        heartbeat-consult validation loop. For every other venue the
        mode is read fresh per submit: only ``enabled`` proceeds. In
        Phase 0 ``reduce_only`` blocks like ``halted`` (a caller's
        reduce assertion is not proof, and authoritative position truth
        does not exist yet), differing only in the observability reason.
        A block runs the distinct interlock-blocked disposition (a
        durable ``order_interlock_blocked`` terminal, then REJECTED) so a
        replayed frame can never execute after the mode later flips to
        ``enabled``. An unreadable mode defers the command without asserting
        that an operator chose to block it.

        Args:
            order: The incoming submit.
            exchange_name: This executor's venue.
            pending: Original frame for a deferred retry. Adoption supersedes the retry.

        Returns:
            True when the submit is blocked or deferred, or the retry lost ownership.
        """
        if exchange_name == ExchangeEnum.PAPER:
            return False
        mode = await self._read_live_trading_mode()
        if pending is not None and not self._owns_deferred_reduction(pending):
            return True
        if mode == _LIVE_TRADING_ENABLED:
            return False
        if mode == _LIVE_TRADING_UNAVAILABLE:
            logger.error("Holding CREATE {} until live mode can be verified", order.client_order_id)
            if pending is not None and not self._defer_possible_reduction(
                order, _INTERLOCK_REASON_MODE_UNAVAILABLE
            ):
                self._forget_pending_order(order.client_order_id)
            return True
        reason = _INTERLOCK_REASON_BY_MODE.get(mode, _INTERLOCK_REASON_MODE_UNAVAILABLE)
        logger.warning(
            f"[{exchange_name}] Order {order.client_order_id} blocked by live-trading "
            f"interlock (mode={mode}, reason={reason}) — distinct interlock disposition"
        )
        await self._handle_interlock_blocked_submit(order, reason)
        return True

    async def _handle_submit_refusal(
        self, order: OrderRequestData, error: LiveSubmitRefusalError | OrderNotionalWireBoundError
    ) -> None:
        """Only explicit policy decisions and definite wire refusals can end dispatch.

        The notional check wraps a failed read with its cause. A direct
        cap violation has no cause, and a wire price refusal is an explicit
        decision made by the adapter before attempting a send. An account that
        couldn't be read decides nothing either. An order that can only reduce
        has used up its retries by the time it is held here.
        """
        if isinstance(error, LiveSubmitRefusalError) and (
            error.refusal_reason == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
            or (
                error.refusal_reason == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
                and error.__cause__ is not None
                and not isinstance(error.__cause__, OrderLimitPriceUnconfirmedError)
            )
        ):
            self._forget_pending_order(order.client_order_id)
            logger.error("Holding CREATE {} without pricing or wallet proof", order.client_order_id)
            return
        await self._handle_interlock_blocked_submit(order, error.refusal_reason)

    async def _handle_interlock_blocked_submit(self, order: OrderRequestData, reason: str) -> None:
        """Give an interlock-blocked submit its redispatch-safe disposition.

        Mirrors :meth:`_handle_breaker_open_submit`: the interlock is
        authoritative not-submitted but NOT a venue rejection, so the
        command must not blind-retry after the mode flips to ``enabled``.
        The sequence records a durable ``order_interlock_blocked`` event
        (IS submit evidence — the dup guard drops any redispatch), CASes
        the command to FAILED, and ONLY THEN publishes REJECTED so the
        engine releases intent. Any step failing parks the entry with
        ``interlock_blocked_pending`` for the recon loop to rerun.

        Args:
            order: The submit refused by the interlock.
            reason: Stable machine-readable reason for the wire REJECTED.
        """
        if await self._complete_interlock_blocked_disposition(order, reason):
            return
        pending = self.pending_orders.get(order.client_order_id)
        if pending is None:
            pending = PendingOrderState(request=order)
            self.pending_orders[order.client_order_id] = pending
        pending.interlock_blocked_pending = True
        pending.interlock_blocked_reason = reason
        logger.warning(
            f"[{self._get_exchange_name()}] interlock disposition incomplete for "
            f"{order.client_order_id} — entry parked, recon retries (engine intent "
            f"stays held until the durable terminal lands)"
        )

    async def _complete_interlock_blocked_disposition(
        self, order: OrderRequestData, reason: str
    ) -> bool:
        """Run the interlock sequence: record, CAS FAILED, publish REJECTED.

        Idempotent for retries: the durable event write is probe-guarded,
        the lifecycle CAS tolerates an already-FAILED row, and the
        REJECTED publish is engine-idempotent. The pending entry is
        popped only on full success. The durable event and command carry
        the canonical ``order_interlock_blocked`` error for mode refusals,
        or the specific durable risk refusal code.

        Args:
            order: The interlock-refused order request.
            reason: Stable machine-readable reason for the wire REJECTED.

        Returns:
            True when the full sequence completed.
        """
        exchange_name = self._get_exchange_name()
        cid = order.client_order_id
        error = (
            reason if reason in _INTERLOCK_REFUSAL_ERROR_CODES else _INTERLOCK_BLOCKED_EVENT_TYPE
        )
        try:
            already_recorded = isinstance(
                self.repository, SQLAlchemyRepository
            ) and await self.repository.has_venue_event(
                self._delivery_identity(cid), _INTERLOCK_BLOCKED_EVENT_TYPE
            )
            if not already_recorded:
                await self._record_venue_event(
                    {
                        "event_type": _INTERLOCK_BLOCKED_EVENT_TYPE,
                        "exchange_name": exchange_name,
                        "instrument": order.instrument,
                        "client_order_id": cid,
                        "side": order.side,
                        "status": TradeCommandStatusEnum.FAILED.value,
                        "error": error,
                        "strategy_tag": order.strategy_tag,
                    }
                )
        except Exception:
            logger.warning(
                f"[{exchange_name}] {_INTERLOCK_BLOCKED_EVENT_TYPE} event write failed "
                f"for {cid} — retrying via recon"
            )
            return False
        if not await self._fail_command_for_interlock(order, error):
            return False
        if not await self._publish_order_status(order, OrderEventEnum.REJECTED, reason=reason):
            logger.warning(
                f"[{exchange_name}] REJECTED publish failed for interlock-blocked {cid} "
                f"— retrying via recon (intent must not silently stay held)"
            )
            return False
        self._forget_pending_order(cid)
        return True

    async def _fail_command_for_interlock(
        self, order: OrderRequestData, error: str = _INTERLOCK_BLOCKED_EVENT_TYPE
    ) -> bool:
        """CAS the interlock-refused command row to FAILED.

        Byte-for-byte the breaker CAS (:meth:`_fail_command_for_breaker`)
        with a durable interlock reason in ``last_error``: STRICT cid
        lookup, already-terminal counts as done, otherwise CAS-advance
        through ``(dispatched, direct_dispatched, created) -> failed``.
        Publishing REJECTED before the durable terminal would let a
        still-CREATED row redispatch after the engine released intent, so
        a DB error fails the sequence.

        Args:
            order: The interlock-refused order request.
            error: Stable durable risk or interlock rejection code.

        Returns:
            True when the row is verifiably terminal (or no SQL
            repository is wired — paper/test mode has no outbox).
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return True
        now = datetime.now(UTC)
        try:
            cmd = await self.repository.get_active_create_command_by_client_order_id(
                order.client_order_id, self._get_exchange_name()
            )
            if cmd is None:
                return True
            if cmd["status"] in _COMMAND_TERMINAL_STATUSES:
                return True
            for expected in (
                TradeCommandStatusEnum.DISPATCHED.value,
                TradeCommandStatusEnum.DIRECT_DISPATCHED.value,
                TradeCommandStatusEnum.CREATED.value,
            ):
                if await self.repository.advance_trade_command_lifecycle(
                    public_id=cmd["public_id"],
                    expected_status=expected,
                    new_status=TradeCommandStatusEnum.FAILED.value,
                    bus_time=now,
                    session_id=cmd["session_id"],
                    sequence_id=cmd["sequence_id"],
                    terminal_at=now,
                    last_error=error,
                ):
                    return True
            current = await self.repository.get_current_trade_command_status(cmd["public_id"])
        except Exception as e:
            logger.warning(
                f"[{self._get_exchange_name()}] interlock FAILED CAS errored for "
                f"{order.client_order_id}: {e}"
            )
            return False
        if current is None or current in _COMMAND_TERMINAL_STATUSES:
            return True
        logger.warning(
            f"[{self._get_exchange_name()}] interlock CAS lost for "
            f"{order.client_order_id} (row at {current}) — retrying via recon"
        )
        return False

    async def _retry_interlock_blocked(self, client_order_id: str) -> None:
        """Rerun one parked interlock disposition from the recon loop.

        Args:
            client_order_id: Key into ``pending_orders``.
        """
        pending = self.pending_orders.get(client_order_id)
        if pending is None or not pending.interlock_blocked_pending:
            return
        if await self._complete_interlock_blocked_disposition(
            pending.request, pending.interlock_blocked_reason
        ):
            logger.info(
                f"[{self._get_exchange_name()}] Recon healed the interlock "
                f"disposition for {client_order_id}"
            )

    async def _finalize_accepted_submit(
        self,
        order: OrderRequestData,
        exchange_order_id: str,
        *,
        adopted: bool = False,
    ) -> None:
        """Record and publish acceptance of a venue-confirmed live order.

        Runs OUTSIDE the submit try/except on purpose: once the venue
        returned an order id the order IS live, so nothing in
        here may publish REJECTED or pop the pending entry. A failed
        durable ``order_accepted`` write is logged CRITICAL and marked
        on the pending entry (``accept_event_pending``) for the recon
        loop to retry — live correctness (engine learns the order is
        accepted, fills correlate via client_by_exchange) takes priority
        over the durable row, which recon heals.

        The order's ``fill_lock`` is held from the moment its venue ID is
        linked until its buffered early fills are booked. A report that ends
        the order can arrive while the acceptance is being stored. Without the
        lock it would close the order first, and the early fill, with its trade
        ID and its fees, would find no order any more. The early fills are
        booked last, because one of them can complete the order and drop its
        entry, which the flags of a failed write or publish still need.

        Args:
            order: The original order request.
            exchange_order_id: Venue-assigned order id from the submit.
            adopted: When True the ACCEPTED publish carries
                ``reason="adopted"`` — the running engine's re-arm
                signal (#155) — and a FAILED publish parks
                ``adopted_accept_publish_pending`` for the recon loop
                to retry (an ordinary acceptance keeps the historical
                fire-and-forget publish: the engine already holds the
                intent it armed at submit time).
        """
        exchange_name = self._get_exchange_name()
        pending = self.pending_orders.get(order.client_order_id)
        if pending is None:
            self.client_by_exchange[exchange_order_id] = order.client_order_id
            await self._announce_accepted_order(order, exchange_order_id, None, adopted=adopted)
            self._try_process_orphaned(exchange_order_id, order.client_order_id)
        else:
            async with pending.fill_lock:
                self.client_by_exchange[exchange_order_id] = order.client_order_id
                await self._announce_accepted_order(
                    order, exchange_order_id, pending, adopted=adopted
                )
                orphans = self.orphaned_executions.pop(exchange_order_id, [])
                await self._book_orphans(orphans, pending, exchange_name)
        logger.info(
            f"[{exchange_name}] Order {order.client_order_id} "
            f"accepted as {exchange_order_id}, waiting for execution"
        )

    async def _announce_accepted_order(
        self,
        order: OrderRequestData,
        exchange_order_id: str,
        pending: PendingOrderState | None,
        *,
        adopted: bool,
    ) -> None:
        """Store the acceptance and publish it, and mark on the entry what failed.

        Args:
            order: The original order request.
            exchange_order_id: Venue-assigned order id.
            pending: The tracked entry, or None when the order isn't tracked.
            adopted: Whether the publish carries the re-arm reason.
        """
        exchange_name = self._get_exchange_name()
        accept_event: RecordVenueEventParams = {
            "event_type": "order_accepted",
            "exchange_name": exchange_name,
            "instrument": order.instrument,
            "exchange_order_id": exchange_order_id,
            "client_order_id": order.client_order_id,
            "side": order.side,
            "strategy_tag": order.strategy_tag,
        }
        try:
            await self._record_venue_event(accept_event)
        except Exception:
            logger.critical(
                f"[{exchange_name}] Order {order.client_order_id} accepted as "
                f"{exchange_order_id} but the order_accepted venue event failed to "
                f"persist — order is LIVE; recon will retry the durable write"
            )
            self._unhealed_accept_events[order.client_order_id] = accept_event
            if pending is not None:
                pending.accept_event_pending = True
        published = await self._publish_order_status(
            order,
            OrderEventEnum.ACCEPTED,
            exchange_order_id,
            reason=_ADOPTED_REARM_REASON if adopted else None,
        )
        if adopted and not published and pending is not None:
            pending.adopted_accept_publish_pending = True
            logger.warning(
                f"[{exchange_name}] adoption ACCEPTED publish failed for "
                f"{order.client_order_id} — the running engine's re-arm signal "
                f"is parked; recon retries until it lands"
            )

    async def _verify_ambiguous_submit(
        self,
        order: OrderRequestData,
        pending: PendingOrderState,
        error: AmbiguousOrderSubmitError | None,
    ) -> bool:
        """Resolve an ambiguous submit against venue truth by client id.

        Up to three lookups, each bounded to 15s. Outcomes:

        - FOUND: the order is live or was — finalize as accepted; an
          already-terminal snapshot is additionally routed through
          ``_reconcile_disappeared_order`` so its fills and terminal
          event project normally.
        - TWO consecutive authoritative not-found answers with consistent
          durable request material: the venue never saw the id — now a SAFE
          definitive rejection. One answer is not enough: closed-order
          listings can lag the submit by seconds. Missing material proof
          leaves the entry parked without declaring a venue rejection.
          Both lookups must start after ``acceptable_until``. Until then the
          venue may still accept a request that it kept waiting, so the entry
          parks and the recon loop asks again.
        - Anything else (lookup unsupported, venue unreachable, mixed
          answers): unresolved — the caller parks the order UNKNOWN.

        WHICH CALLER GETS WHICH SCHEDULE, and why the two differ. This
        routine runs INLINE on ``_order_handler``, the single sequential
        loop that serves submits AND cancels, so every second spent here
        is a second a queued cancel for an unrelated live order waits.
        That cost is only defensible where the delay buys something.

        - Response lost (``venue_answered`` False, or no originating
          error at all — every transport failure, a success without a
          usable order id, and the recon-cycle re-verification of an
          already-parked entry):
          ``_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S``, worst case ~62s
          of blocking. Two rationales carry it, and BOTH are specific to
          a lost response. The venue needs a moment to materialize an
          order this request may have just created, which is why the
          first lookup waits; and during the outages that produce a lost
          response the queued commands behind us would fail venue-side
          anyway, so resolving the current order's truth first is worth
          more than dispatching the next one into the same outage.
        - Venue answered but unclassifiable (``venue_answered`` True —
          Kraken Spot or Futures unmapped refusals):
          ``_AMBIGUOUS_VERIFY_DELAYS_VENUE_ANSWERED_S``, first lookup
          immediate. NEITHER rationale above transfers. The venue is
          healthy and answered synchronously, so the queued cancel
          behind us would have succeeded, and there is nothing in flight
          to materialize — an order under this id is one left resting by
          an earlier outbox delivery, already listed. The common case
          therefore resolves on lookup one with no delay at all.

        The two-consecutive-absence rule is identical on both schedules;
        only the spacing before each read changes. Nothing here is
        allowed to reject on a single ``None``.

        The round right after the submit and one of the recon loop can
        overlap. Once either has adopted the order, the other stops: a
        second acceptance would follow the fill, and an older ``None``
        must not reject the order.

        Args:
            order: The original order request.
            pending: The parked pending entry for the order.
            error: The failure that made the submit ambiguous, or None
                when re-verifying an already-parked entry. It supplies
                the schedule hint and the venue's own words for the
                rejection row; None takes the conservative schedule, and
                loses nothing durable because a parked entry already has
                an ``order_submit_unknown`` row carrying that text.

        Returns:
            True when the order was resolved (accepted or rejected);
            False when verification could not produce an answer.
        """
        async with pending.lookup_lock:
            if pending.exchange_order_id or self._is_forgotten(order, pending):
                return True
            return await self._look_up_ambiguous_submit(order, pending, error)

    def _is_forgotten(self, order: OrderRequestData, pending: PendingOrderState) -> bool:
        """Tell whether an earlier lookup already rejected this order and dropped its entry."""
        return self.pending_orders.get(order.client_order_id) is not pending

    async def _look_up_ambiguous_submit(
        self,
        order: OrderRequestData,
        pending: PendingOrderState,
        error: AmbiguousOrderSubmitError | None,
    ) -> bool:
        """Run one bounded round of lookups while the caller holds ``lookup_lock``.

        Args:
            order: The original order request.
            pending: The parked pending entry for the order.
            error: The failure that made the submit ambiguous, or None.

        Returns:
            True when the order was accepted or rejected, False without an answer.
        """
        exchange_name = self._get_exchange_name()
        if self.exchange_client is None:
            return False
        not_found_streak = 0
        for delay_s in self._ambiguous_verify_delays(error):
            await asyncio.sleep(delay_s)
            asked_at = time.monotonic()
            try:
                async with asyncio.timeout(_AMBIGUOUS_VERIFY_TIMEOUT_S):
                    snapshot = await self.exchange_client.find_order_by_client_id(
                        order.client_order_id, order.instrument
                    )
            except NotImplementedError:
                logger.warning(
                    f"[{exchange_name}] venue cannot verify orders by client id — "
                    f"parking {order.client_order_id} as UNKNOWN"
                )
                return False
            except Exception as e:
                logger.warning(
                    f"[{exchange_name}] ambiguous-submit verification attempt failed "
                    f"for {order.client_order_id}: {e}"
                )
                not_found_streak = 0
                continue
            if pending.exchange_order_id:
                return True
            if snapshot is not None:
                logger.warning(
                    f"[{exchange_name}] Order {order.client_order_id} VERIFIED on venue "
                    f"as {snapshot.id} (status={snapshot.status}) after ambiguous submit"
                )
                if await self._adopt_found_order(order, pending, snapshot):
                    return True
                not_found_streak = 0
                continue
            if asked_at >= pending.acceptable_until:
                not_found_streak += 1
            if not_found_streak >= 2:
                return await self._reject_verified_absent_order(order, error)
        return bool(pending.exchange_order_id)

    async def _reject_verified_absent_order(
        self, order: OrderRequestData, error: AmbiguousOrderSubmitError | None
    ) -> bool:
        """Require durable material before terminalizing two authoritative absences.

        Args:
            order: Original request retained by the parked ambiguous entry.
            error: Original submit failure, or None during later reconciliation.

        Returns:
            True after terminal publication, durable recording and pending removal;
            False when material is unavailable or the terminal publish fails.
        """
        if await self._refuse_inconsistent_command_material(order):
            return False
        exchange_name = self._get_exchange_name()
        logger.warning(
            f"[{exchange_name}] Order {order.client_order_id} verified ABSENT "
            f"on venue (2 consecutive authoritative answers) — safe to reject"
        )
        if not await self._publish_order_status(order, OrderEventEnum.REJECTED):
            logger.warning(
                f"[{exchange_name}] REJECTED publish for "
                f"{order.client_order_id} failed - entry stays parked for "
                f"the next cycle (the engine holds its UNKNOWN guard until "
                f"it actually receives the rejection; popping now would "
                f"strand that guard forever)"
            )
            return False
        await self._record_venue_event(
            {
                "event_type": "order_rejected",
                "exchange_name": exchange_name,
                "instrument": order.instrument,
                "client_order_id": order.client_order_id,
                "side": order.side,
                "error": self._ambiguous_rejection_reason(error),
                "strategy_tag": order.strategy_tag,
            }
        )
        self._forget_pending_order(order.client_order_id)
        return True

    @staticmethod
    def _ambiguous_verify_delays(
        error: AmbiguousOrderSubmitError | None,
    ) -> tuple[float, ...]:
        """Pick the verification spacing the originating failure earns.

        See ``_verify_ambiguous_submit`` for the full argument. In
        short: a lost response may still be materializing an order, so
        the first read waits; a synchronous refusal from a healthy venue
        has nothing to wait for and blocks the sequential command loop
        for no gain.

        Args:
            error: The failure that made the submit ambiguous, or None.

        Returns:
            Per-attempt sleep durations, in order.
        """
        if error is not None and error.venue_answered:
            return _AMBIGUOUS_VERIFY_DELAYS_VENUE_ANSWERED_S
        return _AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S

    @staticmethod
    def _ambiguous_error_summary(error: AmbiguousOrderSubmitError) -> str:
        """Summarize an ambiguous submit error without leaking transport endpoints.

        When the venue answered synchronously, preserve its refusal text with
        any embedded URL redacted. When no usable venue answer arrived, store
        only the exception class name (preferring ``__cause__``) so internal
        proxy or tunnel hostnames, IPs, ports, and URLs never reach durable
        tables, ``GET /api/orders``, or MCP responses. Full details remain in
        server logs.

        Args:
            error: Ambiguous submit failure raised by a venue adapter.

        Returns:
            Safe durable summary string.
        """
        if error.venue_answered:
            return re.sub(r"https?://[^\s,;'\")>]+", "[redacted-url]", str(error), flags=re.I)
        cause = error.__cause__ or error
        return type(cause).__name__

    @staticmethod
    def _ambiguous_rejection_reason(error: AmbiguousOrderSubmitError | None) -> str:
        """Build the durable reason for a verified-absent ambiguous submit.

        The verified absence is what AUTHORIZES the rejection, so it
        leads. When the venue answered synchronously, its refusal text
        is appended (with URLs redacted) because on inline rejection no
        ``order_submit_unknown`` row is produced, and ccxt leaves many
        genuine Kraken refusals (``EOrder:Insufficient margin``,
        ``EOrder:Cannot open position``, ``EOrder:Margin allowance
        exceeded``) unclassified. When the venue did not answer, only
        the error class name is appended so transport or tunnel details
        never leak into durable tables, ``GET /api/orders``, or MCP
        responses.

        Args:
            error: The failure that made the submit ambiguous, or None
                when re-verifying an already-parked entry, whose summary
                is already durable in its ``order_submit_unknown`` row.

        Returns:
            Reason string for the ``order_rejected`` venue event,
            truncated to the 512-char column width. The verified-absence
            clause leads so a truncation can only ever cost the tail of
            the venue text, never the authorization for the rejection.
        """
        reason = "ambiguous submit; venue verified order absent"
        if error is not None:
            summary = ExchangeExecutorService._ambiguous_error_summary(error)
            reason = f"{reason}; originating failure: {summary}"
        return reason[:512]

    def _can_address_snapshot(
        self,
        snapshot: ExchangeOrderSnapshot,
        client_order_id: str,
        *,
        instrument: str,
    ) -> bool:
        """Refuse to adopt a venue order whose id or scope cannot bind to the order.

        The venue answered, so this is not proof that the order is absent. The
        command stays unresolved and later sweeps ask again.

        Args:
            snapshot: Venue order found under the client id.
            client_order_id: Client id the lookup used.
            instrument: Expected instrument of the order being recovered.

        Returns:
            True when the snapshot's id and execution scope match the order.
        """
        if not _is_usable_venue_order_id(snapshot.id):
            logger.critical(
                f"[{self._get_exchange_name()}] Venue found {client_order_id} "
                f"(status={snapshot.status}) but returned an unusable order id "
                f"({snapshot.id!r}) — not adopting it. The order exists on the venue and "
                f"needs operator attention"
            )
            return False
        echoed_cid = getattr(snapshot, "client_order_id", None)
        if echoed_cid and echoed_cid != client_order_id:
            logger.critical(
                f"[{self._get_exchange_name()}] Venue snapshot {snapshot.id} echoed "
                f"client_order_id {echoed_cid!r}, expected "
                f"{client_order_id!r} — refusing cross-order adoption"
            )
            return False
        snap_symbol = getattr(snapshot, "symbol", None)
        if snap_symbol != instrument:
            logger.critical(
                f"[{self._get_exchange_name()}] Venue snapshot {snapshot.id} for "
                f"{client_order_id} belongs to symbol {snap_symbol!r}, expected "
                f"{instrument!r} — refusing cross-symbol adoption"
            )
            return False
        return True

    async def _adopt_found_order(
        self,
        order: OrderRequestData,
        pending: PendingOrderState,
        snapshot: ExchangeOrderSnapshot,
    ) -> bool:
        """Adopt an order the venue confirmed exists under our client id.

        Shared by the ambiguous-submit verifier and the stale-frame
        gate: writes the ``orders`` row that only an answered submit writes
        by itself, then records the venue id on the pending entry (from then
        on reconciliation compares its fills, so the booked ones must be
        known), finalizes acceptance, and — for an already-terminal snapshot —
        drains any buffered orphan fill inline before projecting through
        the disappeared-order reconciler (full WS fidelity, no background
        interleaving).

        LIVE snapshots finalize with ``adopted=True`` so the ACCEPTED
        publish carries the running-engine re-arm marker (#155);
        TERMINAL snapshots keep the plain reason-less ACCEPTED — marking
        them would re-arm an engine for a cancelled/expired order with
        no clearing publish behind it.

        WHY NO OWNERSHIP CHECK IS NEEDED, and why the obvious version of
        that reassurance is wrong. It is NOT true that a
        ``client_order_id`` identifies one command:
        ``trade_commands.client_order_id`` carries a plain non-unique
        index (``ix_trade_commands_client_order_id``), and CANCEL
        commands deliberately reuse the target order's cid — the paired
        guard scanner, both plan-cancel routes, the shared plan cancel
        service and the stranded-cancel re-emit all insert a distinct
        command row under an existing cid on purpose, so the venue can
        be told which order to pull. Anyone writing "cids are unique per
        command" here would be documenting something false.

        The narrower claim is the one that holds and the one adoption
        actually rests on: no two distinct CREATE/SUBMIT commands ever
        share a cid, and only a create/submit can have placed the order
        this snapshot describes. Every mint site issues a fresh uuid7
        per command row (engine emit, plan evaluator, paired-guard
        flatten, the REST and MCP manual-order surfaces — none of which
        lets a caller supply a cid; their replay handle is
        ``idempotency_key``, which is uniquely indexed). No retry mints
        a second row: outbox redelivery re-publishes the SAME row,
        recon redispatch and the unresolved-dispatched sweep advance the
        SAME ``public_id``, and SCD2 successors copy the cid precisely
        because they ARE that one logical command. Replace cannot
        contribute either — ``_process_replace`` is a hard-reject stub
        and nothing in the system inserts a ``replace`` row.

        Cancels are then kept away from adoption structurally rather
        than by luck. A cancel is routed to ``_process_cancel`` and
        never reaches ``_process_order``, so it cannot enter the
        ambiguous-submit verifier at all; and every OTHER caller of this
        method resolves its owning command through
        ``get_active_create_command_by_client_order_id``, which filters
        to create/submit, scopes to the exchange and the active SCD2
        row, and RAISES rather than guessing when more than one matches.
        That raise is the tripwire for the only state that could make
        this adoption wrong, so re-deriving ownership here would add a
        second, weaker copy of a check that already fails closed.

        Args:
            order: The original order request.
            pending: The pending entry tracking the order.
            snapshot: The venue's order snapshot for the client id.

        Returns:
            False when the snapshot's id or scope cannot bind to the order, or
            when the fills that are booked for it already can't be read.
        """
        if not self._can_address_snapshot(
            snapshot, order.client_order_id, instrument=order.instrument
        ):
            return False
        exchange_name = self._get_exchange_name()
        if pending.db_order_id is None and not await self._bind_adopted_order_row(
            order, snapshot, pending
        ):
            pending.submit_ambiguous = True
            return False
        pending.submit_ambiguous = False
        pending.exchange_order_id = snapshot.id
        is_live = snapshot.status in (
            ExchangeOrderStatusEnum.PENDING,
            ExchangeOrderStatusEnum.PENDING_NEW,
            ExchangeOrderStatusEnum.NEW,
            ExchangeOrderStatusEnum.OPEN,
            ExchangeOrderStatusEnum.PARTIALLY_FILLED,
        )
        await self._finalize_accepted_submit(order, snapshot.id, adopted=is_live)
        if not is_live:
            await self._reconcile_disappeared_order(exchange_name, snapshot.id, pending)
        return True

    async def _bind_adopted_order_row(
        self,
        order: OrderRequestData,
        snapshot: ExchangeOrderSnapshot,
        pending: PendingOrderState,
    ) -> bool:
        """Give an adopted order its row, and take over what is booked already.

        A new row starts without fills. A row that existed before can have some,
        and with watermarks at zero the reconciler would book them a second time.
        Only a failed write of a first row lets the adoption go on, see
        :meth:`_repair_adopted_order_row`.

        Args:
            order: The original order request.
            snapshot: The venue's order snapshot for the client id.
            pending: The pending entry being adopted.

        Returns:
            False when the row contradicts the venue, or when the row or its
            fills can't be read. The adoption then waits for the next lookup.
        """
        if not await self._repair_adopted_order_row(order, snapshot, pending):
            return False
        if pending.published_total_record is None or await self._seed_adoption_watermarks(
            pending, order.client_order_id, exchange_order_id=snapshot.id
        ):
            return True
        pending.db_order_id = None
        pending.order_public_id = None
        pending.published_total_record = None
        return False

    async def _handle_ambiguous_submit(
        self, order: OrderRequestData, error: AmbiguousOrderSubmitError
    ) -> None:
        """Park an ambiguously-failed submit in the UNKNOWN state.

        The venue call failed in a way where the order MAY exist on the
        venue. Publishing REJECTED here would fabricate
        state: the engine would clear its in-flight intent and could
        re-emit a replacement order while the original is live, doubling
        exposure. Instead the pending entry is kept and marked
        ``submit_ambiguous`` and venue verification runs inline: a
        bounded lookup by client id that resolves the order to accepted
        (found — including already-terminal, routed through the
        disappeared-order reconciler) or rejected (two consecutive
        authoritative not-found answers). Only when verification cannot
        resolve — venue unreachable, lookup unsupported — does the
        entry park: a non-terminal ``order_submit_unknown`` venue event
        is recorded and an UNKNOWN order event is published that alerts
        the operator.

        The engine hears of it earlier: an UNKNOWN with the reason
        ``ORDER_STATUS_REASON_VENUE_LOOKUP`` goes out before the first
        lookup. The lookups can take longer than the engine's in-flight
        timeout, and without this event it would drop its guard meanwhile.
        That event alerts nobody and is sent once. If the send fails, the
        lookups start anyway and the later event is still retried.

        The durable venue-event write is best-effort here: if it fails
        (likely the same outage), holding the engine guard via the
        UNKNOWN publish matters more than the durable row. The UNKNOWN
        publish itself is retried with short backoff and
        ``unknown_published`` is set ONLY on a confirmed send — a
        swallowed publish failure would leave the engine's in-flight
        timeout free to clear the guard and re-emit while the original
        order may be live. A total publish failure is CRITICAL; the
        recon loop (``_resolve_ambiguous_pending``) re-attempts the
        publish each cycle until a send confirms.

        Args:
            order: The original order request.
            error: The ambiguous failure raised by the venue client.
        """
        exchange_name = self._get_exchange_name()
        pending = self._ensure_pending_order(order)
        pending.submit_ambiguous = True
        if not error.venue_answered:
            pending.acceptable_until = time.monotonic() + self._late_acceptance_s(order)
        logger.error(
            f"[{exchange_name}] Order {order.client_order_id} submit AMBIGUOUS "
            f"(order may exist on venue): {error} (cause: {error.__cause__!r})"
        )
        if not pending.unknown_published:
            await self._publish_order_status(
                order, OrderEventEnum.UNKNOWN, reason=ORDER_STATUS_REASON_VENUE_LOOKUP
            )
        if await self._verify_ambiguous_submit(order, pending, error):
            return
        await self._record_submit_unknown(order, error, exchange_name)
        if not pending.exchange_order_id:
            await self._publish_unknown_until_confirmed(order, pending, exchange_name)

    def _late_acceptance_s(self, order: OrderRequestData) -> float:
        """Return how long the venue may still accept an order whose answer got lost.

        Args:
            order: The order that was sent.

        Returns:
            Seconds from now, in which the venue's not knowing the order proves nothing.
        """
        return self.LATE_ACCEPTANCE_S

    def _ensure_pending_order(self, order: OrderRequestData) -> PendingOrderState:
        """Return the existing pending state for an order or create it."""
        pending = self.pending_orders.get(order.client_order_id)
        if pending is None:
            pending = PendingOrderState(request=order)
            self.pending_orders[order.client_order_id] = pending
        return pending

    async def _record_submit_unknown(
        self,
        order: OrderRequestData,
        error: AmbiguousOrderSubmitError,
        exchange_name: OrderExchange,
    ) -> None:
        """Persist best-effort venue evidence for an ambiguous submit."""
        try:
            await self._record_venue_event(
                {
                    "event_type": "order_submit_unknown",
                    "exchange_name": exchange_name,
                    "instrument": order.instrument,
                    "client_order_id": order.client_order_id,
                    "side": order.side,
                    "error": self._ambiguous_error_summary(error),
                    "strategy_tag": order.strategy_tag,
                }
            )
        except Exception:
            logger.critical(
                f"[{exchange_name}] order_submit_unknown venue event failed to persist "
                f"for {order.client_order_id} — still publishing UNKNOWN to hold the "
                f"engine guard"
            )

    async def _publish_unknown_until_confirmed(
        self,
        order: OrderRequestData,
        pending: PendingOrderState,
        exchange_name: OrderExchange,
    ) -> None:
        """Publish UNKNOWN status with short retries until one send confirms."""
        if pending.unknown_published:
            return
        for delay_s in (0.0, 0.5, 2.0):
            if delay_s:
                await asyncio.sleep(delay_s)
            published = (
                await self._publish_order_status(order, OrderEventEnum.UNKNOWN)
                if pending.unknown_reason is None
                else await self._publish_order_status(
                    order, OrderEventEnum.UNKNOWN, reason=pending.unknown_reason
                )
            )
            if published:
                pending.unknown_published = True
                return
        logger.critical(
            f"[{exchange_name}] UNKNOWN order event for {order.client_order_id} "
            f"could not be published after retries — engine guard may clear on "
            f"timeout; operator must verify this order on the venue"
        )

    def _expected_amount_for_exchange_order(self, exchange_order_id: str) -> float | None:
        """Return the tracked original order size for ``exchange_order_id``, if known."""
        client_id = self.client_by_exchange.get(exchange_order_id, "")
        holder = self.pending_orders.get(client_id) if client_id else None
        if holder is None:
            return None
        return float(holder.request.quantity)

    async def _cancel_order_for_expected_amount(
        self,
        exchange_oid: str,
        instrument: str,
        expected_amount: float | None,
    ) -> ExchangeOrderSnapshot:
        """Cancel an order, forwarding ``expected_amount`` to Kraken Futures."""
        client = self._require_exchange_client()
        if isinstance(client, KrakenFuturesExchangeClient) and expected_amount is not None:
            return await client.cancel_order(
                exchange_oid,
                instrument,
                expected_amount=expected_amount,
            )
        return await client.cancel_order(exchange_oid, instrument)

    async def _get_order_for_expected_amount(
        self,
        exchange_oid: str,
        instrument: str,
        expected_amount: float | None,
    ) -> ExchangeOrderSnapshot:
        """Fetch an order snapshot, passing ``expected_amount`` to Kraken Futures."""
        client = self._require_exchange_client()
        if isinstance(client, KrakenFuturesExchangeClient) and expected_amount is not None:
            return await client.get_order(
                exchange_oid,
                instrument,
                expected_amount=expected_amount,
            )
        return await client.get_order(exchange_oid, instrument)

    @staticmethod
    def _update_cancel_fill_floor(
        holder: PendingOrderState,
        *,
        reported_filled: float,
        proven_filled: float | None,
    ) -> None:
        """Update proven vs unproven cancel-fill floors without permanent conflict latching."""
        if proven_filled is not None:
            holder.cancel_proven_filled = (
                proven_filled
                if holder.cancel_proven_filled is None
                else max(holder.cancel_proven_filled, proven_filled)
            )
            holder.cancel_unproven_filled = 0.0
            holder.cancel_reported_filled = holder.cancel_proven_filled
            return
        if holder.cancel_proven_filled is None:
            holder.cancel_unproven_filled = max(holder.cancel_unproven_filled, reported_filled)
            holder.cancel_reported_filled = holder.cancel_unproven_filled

    async def _process_cancel(self, cancel: OrderCancelData) -> None:
        """Cancel an existing order on the exchange.

        Cleanup waits for terminal evidence, any reported fill gap, and
        the order-row update. The order's ``fill_lock`` serializes cleanup
        with fill booking. Retained correlation lets a late stream fill
        or a reconciliation correction book before the order is removed.

        Args:
            cancel: Cancel request data containing order ID to cancel.
        """
        exchange_name = self._get_exchange_name()
        pin_cid = self.client_by_exchange.get(cancel.exchange_order_id, cancel.client_order_id)
        if pin_cid:
            self._in_flight_cancel_cids[pin_cid] = self._in_flight_cancel_cids.get(pin_cid, 0) + 1
        try:
            try:
                result = await self._cancel_order_for_expected_amount(
                    cancel.exchange_order_id,
                    cancel.instrument,
                    self._expected_amount_for_exchange_order(cancel.exchange_order_id),
                )
            except AmbiguousOrderCancelError as exc:
                await self._resolve_ambiguous_cancel(cancel, exchange_name, exc)
                return
            except Exception as e:
                logger.error(
                    f"[{exchange_name}] Error cancelling order {cancel.exchange_order_id}: {e}"
                )
                await self._settle_refused_cancel(cancel, exchange_name, str(e) or type(e).__name__)
                return
            await self._handle_cancel_result(cancel, result, exchange_name)
        finally:
            if pin_cid:
                remaining = self._in_flight_cancel_cids.get(pin_cid, 0) - 1
                if remaining > 0:
                    self._in_flight_cancel_cids[pin_cid] = remaining
                else:
                    self._in_flight_cancel_cids.pop(pin_cid, None)

    async def _settle_refused_cancel(
        self, cancel: OrderCancelData, exchange_name: OrderExchange, error: str
    ) -> None:
        """Publish a refused cancel and record it on its durable command.

        A venue also refuses a cancel for an order that already ended, so the
        order is read back first. An order that is cancelled completes the
        cancel. One that still works marks this attempt ``failed``, which
        lets the live halt sweep retry it. So does an order that can't be read
        in time, if the venue's client reports only proven refusals as such,
        see :attr:`CANCEL_REFUSAL_IS_PROVEN`. Any other answer leaves the
        command as sent, and reconciliation settles it from the order's end.
        """
        snapshot = await self._read_back_cancel_target(cancel, exchange_name)
        if snapshot is not None and snapshot.status == ExchangeOrderStatusEnum.CANCELED:
            await self._handle_cancel_result(cancel, snapshot, exchange_name)
            return
        await self._publish_cancel_event(cancel, OrderEventEnum.REJECTED)
        if snapshot is not None or self.CANCEL_REFUSAL_IS_PROVEN:
            await self._record_refused_cancel(cancel, snapshot, error)

    async def _read_back_cancel_target(
        self, cancel: OrderCancelData, exchange_name: OrderExchange
    ) -> ExchangeOrderSnapshot | None:
        """Read the order behind a refused durable cancel, or None when unknown."""
        if cancel.command_public_id is None:
            return None
        try:
            return await self._read_order_after_cancel(cancel)
        except Exception as exc:
            logger.warning(
                "[{}] Cancel outcome unknown for {}: read-back failed: {}",
                exchange_name,
                cancel.exchange_order_id,
                str(exc) or type(exc).__name__,
            )
            return None

    async def _read_order_after_cancel(self, cancel: OrderCancelData) -> ExchangeOrderSnapshot:
        """Read the order behind an unclear cancel, but don't wait long for the answer.

        Args:
            cancel: Cancel that the venue refused, or whose outcome is unknown.

        Returns:
            The venue's view of the order.

        Raises:
            TimeoutError: If the venue gives no answer in time.
            Exception: If the read fails.
        """
        async with asyncio.timeout(_CANCEL_READ_BACK_TIMEOUT_S):
            return await self._get_order_for_expected_amount(
                cancel.exchange_order_id,
                cancel.instrument,
                self._expected_amount_for_exchange_order(cancel.exchange_order_id),
            )

    async def _record_refused_cancel(
        self, cancel: OrderCancelData, snapshot: ExchangeOrderSnapshot | None, error: str
    ) -> None:
        """Mark one cancel attempt failed unless the venue shows that its order has ended."""
        if (
            cancel.command_public_id is None
            or (snapshot is not None and snapshot.status not in _WORKING_VENUE_STATUSES)
            or not isinstance(self.repository, SQLAlchemyRepository)
        ):
            return
        try:
            await fail_cancel_command(
                self.repository, cancel.command_public_id, error, self._tracker
            )
        except Exception as exc:
            logger.error(
                "[{}] Refused cancel {} could not be recorded, reconciliation settles it: {}",
                cancel.exchange,
                cancel.command_public_id,
                exc,
            )

    async def _resolve_ambiguous_cancel(
        self,
        cancel: OrderCancelData,
        exchange_name: OrderExchange,
        error: AmbiguousOrderCancelError,
    ) -> None:
        """Read back the order and retain correlation until cancellation is confirmed."""
        logger.warning(
            "[{}] Cancel outcome unknown for {}: {}", exchange_name, cancel.exchange_order_id, error
        )
        reason = str(error) or "ambiguous cancel outcome"
        try:
            result = await self._read_order_after_cancel(cancel)
        except Exception as exc:
            failure = str(exc) or type(exc).__name__
            logger.warning(
                "[{}] Cancel read-back failed for {}: {}",
                exchange_name,
                cancel.exchange_order_id,
                failure,
            )
            reason = f"{reason}; read-back failed: {failure}"
        else:
            if result.status == ExchangeOrderStatusEnum.CANCELED:
                await self._handle_cancel_result(cancel, result, exchange_name)
                return
            reason = f"{reason}; read-back status: {result.status}"
        await self._publish_cancel_event(cancel, OrderEventEnum.UNKNOWN, reason=reason)

    async def _is_journaled(self, holder: PendingOrderState, exchange: OrderExchange) -> bool:
        """Check whether the one-shot journal owns an order, also after a restart."""
        if holder.oneshot is None:
            holder.oneshot = await self._recovered_oneshot(holder.request.client_order_id, exchange)
        return holder.oneshot is True

    async def _confirmed_non_journaled(
        self, holder: PendingOrderState, exchange: OrderExchange
    ) -> bool:
        """Return True only when the one-shot journal affirmatively does not own ``holder``."""
        if holder.oneshot is None:
            holder.oneshot = await self._recovered_oneshot(holder.request.client_order_id, exchange)
        return holder.oneshot is False

    async def _review_unproven_cancel(
        self, holder: PendingOrderState, exchange_name: OrderExchange
    ) -> bool:
        """Keep tracking a live order whose cancel did not prove its final fill.

        A cancel reply without quantities can arrive before the last trade. The
        terminal and ``CANCELLED`` are not delayed, but the order stays
        correlated so that trade still books. The private stream terminal, or a
        venue read once the interval has passed, ends the review. The journal
        owns one-shot orders, so they are never reviewed.

        Args:
            holder: Tracked order whose fill lock the caller holds.
            exchange_name: Executor exchange.

        Returns:
            True while tracking must stay in place.
        """
        if not await self._may_review_end(holder, exchange_name):
            return False
        if holder.terminal_review_at is None:
            if isinstance(self.exchange_client, KrakenFuturesExchangeClient):
                holder.start_native_review()
            else:
                holder.terminal_review_at = time.monotonic() + TERMINAL_REVIEW_SECONDS
        return holder.review_continues()

    async def _may_review_end(
        self, holder: PendingOrderState, exchange_name: OrderExchange
    ) -> bool:
        """Say whether the end of an order still needs a venue read to prove its fill."""
        return (
            exchange_name != ExchangeEnum.PAPER
            and holder.request.mode == ExecutionModeEnum.LIVE
            and holder.cancel_proven_filled is None
            and not await self._is_journaled(holder, exchange_name)
        )

    async def _handle_cancel_result(
        self,
        cancel: OrderCancelData,
        result: ExchangeOrderSnapshot,
        exchange_name: OrderExchange,
    ) -> None:
        """Publish and persist the result of a venue cancel attempt.

        Once the venue has confirmed the cancel, no error leads to a
        ``REJECTED`` event: the confirmed terminal is recorded, or held
        for the reconciliation retry, and ``CANCELLED`` is published.
        While tracking is held for fills (a blocked recovery, a queued
        fill, or a cancel fill not yet booked) ``CANCELLED`` is withheld:
        reconciliation books the fills and then publishes the terminal.
        A stronger REST result for a recently retired live order restores
        tracking and reopens the order row so the trailing fill is booked.
        """
        if result and result.status == ExchangeOrderStatusEnum.CANCELED:
            reported_filled = float(result.filled or 0.0)
            proven_filled = _proven_cancelled_fill(result)
            client_id = self.client_by_exchange.get(
                cancel.exchange_order_id, cancel.client_order_id
            )
            holder = self.pending_orders.get(client_id)
            if holder is None and client_id in self._retired_pending:
                retired = self._retired_pending[client_id]
                async with retired.fill_lock:
                    if self._resume_terminal_increase(
                        retired, cancel.exchange_order_id, reported_filled
                    ):
                        await self._reopen_terminal_gap(retired, exchange_name)
                        if proven_filled is not None:
                            await self._record_confirmed_cancel_terminal(
                                cancel, retired, exchange_name, proven_filled
                            )
                        holder = retired
            if await self._finalize_successful_cancel(
                cancel,
                exchange_name,
                reported_filled,
                proven_filled=proven_filled,
            ):
                if holder is not None:
                    await self._is_journaled(holder, exchange_name)
                pub_qty = self._published_cancel_quantity(
                    exchange_name, holder, proven_filled, reported_filled
                )
                published = await self._publish_cancel_event(
                    cancel,
                    OrderEventEnum.CANCELLED,
                    cumulative_filled_quantity=pub_qty,
                    holder=holder,
                )
                if holder is not None and published:
                    holder.terminal_published = True
                    holder.terminal_filled_quantity = pub_qty or 0.0
                logger.info(
                    f"[{exchange_name}] Order {cancel.exchange_order_id} cancelled successfully"
                )
            return
        await self._publish_cancel_event(cancel, OrderEventEnum.REJECTED)
        if result is not None:
            await self._record_refused_cancel(
                cancel, result, f"venue reports the order {result.status} after the cancel"
            )
        logger.warning(f"[{exchange_name}] Cancel request for {cancel.exchange_order_id} failed")

    @staticmethod
    def _published_cancel_quantity(
        exchange_name: OrderExchange,
        holder: PendingOrderState | None,
        proven_filled: float | None,
        reported_filled: float,
    ) -> float | None:
        """Choose the positive live cumulative fill to publish on a cancel event.

        Args:
            exchange_name: Executor exchange name.
            holder: Tracked or retired pending order state, if any.
            proven_filled: Venue-proven final fill quantity, when known.
            reported_filled: Reported filled quantity from the cancel response.

        Returns:
            Positive finite cumulative fill quantity for live orders, else ``None``.
        """
        if exchange_name == ExchangeEnum.PAPER:
            return None
        if holder is not None and holder.oneshot is True:
            return None
        for candidate in (
            holder.cancel_proven_filled if holder is not None else None,
            proven_filled,
            reported_filled,
        ):
            if is_positive_finite(candidate):
                return float(candidate)
        return None

    def _resume_terminal_increase(
        self, holder: PendingOrderState, venue_id: str, reported: float | None
    ) -> bool:
        """Restore the locked route for a stronger terminal after cleanup.

        A holder whose recovery registration failed is never restored. Its
        partial replay is not a state a retry can continue from.

        Args:
            holder: Retired pending order state whose ``fill_lock`` is held.
            venue_id: Venue order ID from the late terminal report.
            reported: Newly reported filled quantity.

        Returns:
            Whether the original confirmation handler should track this increase.
        """
        known = max(holder.last_seen_cum_qty, holder.cancel_reported_filled)
        if (
            holder.recovery_failed
            or holder.request.mode != ExecutionModeEnum.LIVE
            or holder.oneshot is True
            or not is_positive_finite(reported)
            or covers_fill_quantity(known, reported)
        ):
            return False
        client_id = holder.request.client_order_id
        resolved_venue_id = holder.exchange_order_id or venue_id
        self._retired_pending.pop(client_id, None)
        self.pending_orders[client_id] = holder
        if resolved_venue_id:
            self.client_by_exchange[resolved_venue_id] = client_id
            self._try_process_orphaned(resolved_venue_id, client_id)
        return True

    async def _reopen_terminal_gap(
        self, pending: PendingOrderState, exchange: OrderExchange
    ) -> None:
        """Restore durable recovery for a projected order with a newly discovered gap.

        Args:
            pending: Resumed pending order state.
            exchange: Executor exchange name.
        """
        if not isinstance(pending.terminal_row_projection, ExchangeOrderStatusEnum):
            return
        await self._project_terminal_order_row(
            pending, ExchangeOrderStatusEnum.OPEN, pending.exchange_order_id or "", exchange
        )

    async def _finalize_successful_cancel(
        self,
        cancel: OrderCancelData,
        exchange_name: OrderExchange,
        reported_filled: float = 0.0,
        *,
        proven_filled: float | None = None,
    ) -> bool:
        """Finalize a venue-confirmed cancel under the tracked order's fill lock.

        Publish queued fills first; while any stays queued, keep correlation
        so reconciliation replays it before the terminal. A cancel response
        whose filled quantity exceeds the booked quantity is held the same
        way, with an error, so reconciliation books the remainder from the
        venue before the terminal. Keep correlation until terminal evidence
        and any applicable order-row update succeed. This leaves a failed
        projection eligible for reconciliation and an active row eligible for
        startup recovery. An untracked order still gets a terminal attempt
        using its durable create or submit command.

        Args:
            cancel: The cancel request the venue confirmed.
            exchange_name: Executor exchange, for lookups and logs.
            reported_filled: Filled quantity in the venue's cancel response.
            proven_filled: Final cumulative fill the venue reported, when proven.

        Returns:
            False while tracking is held for fills, so ``CANCELLED`` must wait
            and ``cancel_event_held`` is set. True when ``CANCELLED`` may
            publish now; that clears ``cancel_event_held``.
        """
        client_id = self.client_by_exchange.get(cancel.exchange_order_id, cancel.client_order_id)
        holder = self.pending_orders.get(client_id)
        if holder is None or holder.recovery_failed:
            self.client_by_exchange.pop(cancel.exchange_order_id, None)
            await self._record_confirmed_cancel_terminal(cancel, None, exchange_name, proven_filled)
            return True
        async with holder.fill_lock:
            if holder.recovery_failed:
                await self._record_confirmed_cancel_terminal(
                    cancel, None, exchange_name, proven_filled
                )
                return True
            tracked_before_drain = self.pending_orders.get(client_id) is holder
            holder.confirmed_requested_cancel = cancel
            self._update_cancel_fill_floor(
                holder,
                reported_filled=reported_filled,
                proven_filled=proven_filled,
            )
            if not await self._drain_unpublished_fills(
                holder, cancel.exchange_order_id, exchange_name
            ) or self._cancel_fill_unbooked(holder, exchange_name):
                holder.cancel_event_held = True
                await self._keep_reported_fill(holder, cancel.exchange_order_id, exchange_name)
                return False
            holder.cancel_event_held = False
            if tracked_before_drain and self.pending_orders.get(client_id) is not holder:
                return False
            if (
                first := holder.stream_terminal_pending
            ) is not None and first.exec_type == "expired":
                await self._handle_cancellation(
                    replace(first, cum_qty=holder.cancel_proven_filled),
                    first.order_id,
                    client_id,
                    exchange_name,
                )
                return False
            if not await self._record_confirmed_cancel_terminal(
                cancel, holder, exchange_name, holder.cancel_proven_filled
            ):
                return True
            if self.pending_orders.get(
                client_id
            ) is not holder or await self._review_unproven_cancel(holder, exchange_name):
                return True
            if await self._project_terminal_order_row(
                holder, ExchangeOrderStatusEnum.CANCELED, cancel.exchange_order_id, exchange_name
            ):
                self.client_by_exchange.pop(cancel.exchange_order_id, None)
                self._forget_pending_order(client_id)
        return True

    @staticmethod
    def _cancel_fill_unbooked(holder: PendingOrderState, exchange_name: OrderExchange) -> bool:
        """Hold a cancel whose response reports more fill than was booked.

        Returns:
            True when the terminal must wait for reconciliation to book the rest.
        """
        if covers_fill_quantity(holder.last_seen_cum_qty, holder.cancel_reported_filled):
            return False
        logger.error(
            f"[{exchange_name}] Cancel for {holder.request.client_order_id} HELD: the "
            f"cancel reports {holder.cancel_reported_filled} filled but only "
            f"{holder.last_seen_cum_qty} is booked. Tracking stays, so reconciliation "
            f"books the remainder from the venue before the terminal"
        )
        return True

    async def _project_terminal_order_row(
        self,
        pending: PendingOrderState | None,
        status: ExchangeOrderStatusEnum,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Project durable terminal evidence onto the order row when applicable.

        A missing repository or tracker is a startup configuration fault.
        Park that projection until restart while preserving correlation. A
        database write failure remains retryable. Remember a successful
        write in case cancellation interrupts a subsequent stream publish.

        Args:
            pending: Tracked order whose fill lock the caller holds, if any.
            status: Terminal status or OPEN to resume recovery for a stronger report.
            exchange_order_id: Venue order id for the log.
            exchange_name: Executor exchange, for the log.

        Returns:
            True when the row was projected or there is no row to update.
        """
        if pending is None or pending.db_order_id is None:
            return True
        if pending.terminal_row_projection != "pending" and status != ExchangeOrderStatusEnum.OPEN:
            return isinstance(pending.terminal_row_projection, ExchangeOrderStatusEnum)

        client_id = pending.request.client_order_id
        failure_message = (
            f"[{exchange_name}] Terminal order row update failed for {client_id} "
            f"(exchange {exchange_order_id})"
        )
        try:
            exchange_client = self._require_exchange_client()
            if exchange_client.repository is None or exchange_client._tracker is None:
                pending.terminal_row_projection = "blocked"
                logger.error(
                    f"{failure_message}. Exchange client repository or tracker is missing. "
                    "Restore configuration and restart the executor to resume projection."
                )
                return False
            updated_order_id = await exchange_client._log_order_update_to_db(
                db_order_id=pending.db_order_id,
                status=status,
            )
        except Exception:
            logger.exception(failure_message)
            return False
        if updated_order_id is None:
            logger.error(failure_message)
            return False
        pending.db_order_id = updated_order_id
        pending.terminal_row_projection = (
            "pending" if status == ExchangeOrderStatusEnum.OPEN else status
        )
        return True

    async def _record_confirmed_cancel_terminal(
        self,
        cancel: OrderCancelData,
        holder: PendingOrderState | None,
        exchange_name: OrderExchange,
        filled: float | None = None,
    ) -> bool:
        """Record the confirmed cancel's ``order_terminal`` once, or hold it for retry.

        The cancel carries the target order's client order id. The
        instrument and strategy tag follow :meth:`_order_terminal_metadata`;
        when that lookup or the record-once insert raises, or when required
        venue-event identifiers are missing or empty on a SQL repository,
        the terminal is queued in the retry map with whatever metadata is
        known, and the reconciliation retry completes it (or emits the WARN
        drop metric if it remains unresolvable).

        Args:
            cancel: The cancel request the venue confirmed.
            holder: The tracked entry the caller locked, or ``None``.
            exchange_name: Executor exchange, for lookups and logs.
            filled: Final cumulative fill the venue reported, when proven.

        Returns:
            True when the evidence was recorded, already existed, or the
            repository keeps no venue events. False when evidence is held.
        """
        client_order_id = cancel.client_order_id
        params = self._order_terminal_params(
            _OrderTerminalSpec(
                exchange_name=exchange_name,
                instrument=cancel.instrument,
                exchange_order_id=cancel.exchange_order_id,
                client_order_id=client_order_id,
                status="canceled",
                proven_cum=filled,
            )
        )
        instrument = await self._record_or_hold_order_terminal(
            client_order_id, params, holder, exchange_name
        )
        if instrument is not None:
            return True
        if client_order_id not in self._requested_cancel_terminal_held_cids:
            self._requested_cancel_terminal_held_cids.add(client_order_id)
            self.requested_cancel_terminal_held_count += 1
            logger.warning(
                f"[{exchange_name}] Requested cancel order_terminal held for {client_order_id} "
                f"(exchange {cancel.exchange_order_id}). If evidence remains missing, "
                f"run G3-C repair tool (snapper repair-cancel-targets)"
            )
        return False

    @staticmethod
    def _order_terminal_params(spec: _OrderTerminalSpec) -> RecordVenueEventParams:
        """Build ``order_terminal`` params carrying the venue-proven final fill.

        ``cum_fill_size`` records only a final cumulative fill that the venue
        proved on the terminal response or Kraken stream terminal; quantity-less
        replies leave it ``None`` so live-halt reduction proof never reads an
        unproven reply as zero filled.

        Args:
            spec: Exchange, instrument, identifiers, terminal status, and
                venue-proven cumulative fill quantity (or ``None``).

        Returns:
            The params for :meth:`_record_or_hold_order_terminal`.
        """
        return {
            "event_type": "order_terminal",
            "exchange_name": spec.exchange_name,
            "instrument": spec.instrument,
            "exchange_order_id": spec.exchange_order_id,
            "client_order_id": spec.client_order_id,
            "status": spec.status,
            "cum_fill_size": spec.proven_cum,
        }

    @staticmethod
    def _order_terminal_identifiers_complete(params: RecordVenueEventParams) -> bool:
        """Return True when ``order_terminal`` params carry non-empty required identifiers."""
        return bool(
            params.get("event_type") and params.get("exchange_name") and params.get("instrument")
        )

    async def _record_or_hold_order_terminal(
        self,
        client_order_id: str,
        params: RecordVenueEventParams,
        holder: PendingOrderState | None,
        exchange_name: OrderExchange,
    ) -> str | None:
        """Resolve terminal metadata and record once, holding for retry on failure.

        Resolves the canonical instrument and strategy tag inside the ``try``
        block so a metadata lookup failure leaves ``strategy_tag`` absent in
        ``params`` and the reconciliation retry re-resolves it. Distinguishes
        all three non-inserted outcomes on the ``order_terminal`` hold path:
        a non-SQL repository keeps no venue events and proceeds normally; a SQL
        repository whose ``insert_order_terminal_once`` returns ``False``
        because the row already existed proceeds since durable evidence is
        already present; and a SQL repository whose required identifiers
        (``event_type``, ``exchange_name``, ``instrument``) are missing or
        empty skips :meth:`_record_order_terminal_once`, strips
        ``strategy_tag``, holds the terminal in ``_unrecorded_order_terminals``
        so the retry can re-resolve metadata (or emit the G3-C WARN drop metric
        if unresolvable), and returns ``None`` so callers never terminalize an
        ``Order`` row without durable evidence. Normal exceptions also enqueue
        via :meth:`_hold_unrecorded_order_terminal`; ``asyncio.CancelledError``
        inherits from ``BaseException`` and propagates without being held.

        Args:
            client_order_id: Target order's client order id.
            params: Base ``order_terminal`` params carrying fallback
                ``instrument``, ``exchange_order_id``, ``client_order_id``,
                ``exchange_name``, and ``status``.
            holder: Tracked entry whose ``fill_lock`` the caller holds, or ``None``.
            exchange_name: Executor exchange identifier.

        Returns:
            Resolved instrument when the durable write succeeded (or a SQL
            terminal already existed, or the repository is non-SQL), or
            ``None`` when the terminal was held for retry.
        """
        fallback_instrument = params.get("instrument", "")
        is_sql_repo = isinstance(self.repository, SQLAlchemyRepository)
        try:
            instrument, strategy_tag = await self._order_terminal_metadata(
                client_order_id, holder, exchange_name, fallback_instrument
            )
            params["instrument"] = instrument
            if is_sql_repo and not self._order_terminal_identifiers_complete(params):
                params.pop("strategy_tag", None)
                self._hold_unrecorded_order_terminal(client_order_id, params, exchange_name)
                return None
            params["strategy_tag"] = strategy_tag
            await self._record_order_terminal_once(params)
        except Exception:
            self._hold_unrecorded_order_terminal(client_order_id, params, exchange_name)
            return None
        self._clear_recorded_order_terminal(client_order_id)
        return instrument

    def _clear_recorded_order_terminal(self, client_order_id: str) -> None:
        """Clear retry and diagnostic episode state after durable evidence is confirmed."""
        self._unrecorded_order_terminals.pop(client_order_id, None)
        self._unrecorded_order_terminal_dropped_cids.discard(client_order_id)
        self._requested_cancel_terminal_held_cids.discard(client_order_id)

    def _forget_pending_order(self, client_order_id: str) -> PendingOrderState | None:
        """Remove the pending order and end its terminal diagnostic episodes.

        Clearing the WARN and metric dedup entry here bounds the set to tracked
        orders and lets a later episode for the same id report a drop again.

        Args:
            client_order_id: Id of the order to forget.

        Returns:
            The removed pending order state, if present.
        """
        pending = self.pending_orders.pop(client_order_id, None)
        if pending is not None:
            pending.terminal_review_at = None
        self._unrecorded_order_terminal_dropped_cids.discard(client_order_id)
        self._requested_cancel_terminal_held_cids.discard(client_order_id)
        if pending is not None:
            self._retire_pending(pending)
        return pending

    def _retire_pending(self, pending: PendingOrderState) -> None:
        """Remember a closed live terminal so a stronger REST result can resume it.

        A cancel request can still be waiting on the venue when the stream
        terminal and its fill close the order. Unpinned entries are bounded to
        ``_RETIRED_PENDING_MAX``; entries with an active in-flight cancel
        command stay pinned until the cancel completes so busy traffic cannot
        evict them.
        """
        if pending.request.mode != ExecutionModeEnum.LIVE or (
            pending.stream_terminal_pending is None and pending.confirmed_requested_cancel is None
        ):
            return
        client_id = pending.request.client_order_id
        self._retired_pending.pop(client_id, None)
        self._retired_pending[client_id] = pending
        while len(self._retired_pending) > _RETIRED_PENDING_MAX:
            evict_id = next(
                (cid for cid in self._retired_pending if cid not in self._in_flight_cancel_cids),
                None,
            )
            if evict_id is None:
                break
            self._retired_pending.pop(evict_id, None)

    def _record_unrecorded_order_terminal_drop(
        self,
        client_order_id: str,
        params: RecordVenueEventParams,
        exchange_name: OrderExchange,
        reason: str,
    ) -> None:
        """Record the WARN metric once per episode when a held terminal is dropped.

        ``unrecorded_order_terminal_drop_count`` counts distinct stuck terminals
        per episode rather than repeated reconciliation cycles: WARN and
        counter increment run only when ``client_order_id`` is not yet in
        ``_unrecorded_order_terminal_dropped_cids``. To keep the set strictly
        bounded, entries are cleared when recording succeeds, when the order
        leaves ``pending_orders``, at shutdown, or immediately upon drop/eviction
        whenever the order is no longer tracked in ``pending_orders`` so
        eviction of untracked orders can never leave orphans. Emits a WARN
        log pointing operators to the G3-C repair tool
        (``snapper repair-cancel-targets``). An unresolvable requested cancel
        also logs the first drop at CRITICAL even if its hold was reported.

        Args:
            client_order_id: Dropped order's client order id.
            params: Held terminal params for context.
            exchange_name: Executor exchange, for logs.
            reason: Why the held entry was dropped.
        """
        if client_order_id not in self._unrecorded_order_terminal_dropped_cids:
            self.unrecorded_order_terminal_drop_count += 1
            if (
                reason == "incomplete terminal identifiers"
                and client_order_id in self._requested_cancel_terminal_held_cids
            ):
                logger.critical(
                    f"[{exchange_name}] Dropped requested cancel order_terminal for "
                    f"{client_order_id} (exchange {params.get('exchange_order_id')}) "
                    f"because of {reason}"
                )
            logger.warning(
                f"[{exchange_name}] Order terminal without order_terminal evidence for "
                f"{client_order_id} (exchange {params.get('exchange_order_id')}, "
                f"reason={reason}); run G3-C repair tool (snapper repair-cancel-targets) "
                f"(total drops: {self.unrecorded_order_terminal_drop_count})"
            )
        if client_order_id in self.pending_orders:
            self._unrecorded_order_terminal_dropped_cids.add(client_order_id)
        else:
            self._unrecorded_order_terminal_dropped_cids.discard(client_order_id)
            self._requested_cancel_terminal_held_cids.discard(client_order_id)

    def _hold_unrecorded_order_terminal(
        self,
        client_order_id: str,
        params: RecordVenueEventParams,
        exchange_name: OrderExchange,
    ) -> None:
        """Queue a confirmed terminal for the reconciliation retry, bounded.

        The map is bounded by ``_UNRECORDED_ORDER_TERMINAL_LIMIT``; when it
        is full the oldest entry is dropped with a critical log and the
        per-episode WARN drop metric/log pointing operators to G3-C repair
        (evicted entries that are no longer tracked in ``pending_orders`` are
        discarded from ``_unrecorded_order_terminal_dropped_cids`` so no
        orphans remain). The enqueue itself logs at critical level with both
        order ids, because the map does not survive a restart.

        Args:
            client_order_id: Target order's client order id, the map key.
            params: The terminal event, with the metadata known so far.
            exchange_name: Executor exchange, for the logs.
        """
        if (
            client_order_id not in self._unrecorded_order_terminals
            and len(self._unrecorded_order_terminals) >= _UNRECORDED_ORDER_TERMINAL_LIMIT
        ):
            dropped = next(iter(self._unrecorded_order_terminals))
            dropped_params = self._unrecorded_order_terminals.pop(dropped)
            logger.critical(
                f"[{exchange_name}] Unrecorded order_terminal retry map full: dropped the "
                f"oldest entry for {dropped}; its terminal must be recorded by repair"
            )
            self._record_unrecorded_order_terminal_drop(
                dropped, dropped_params, exchange_name, "retry map full"
            )
        self._unrecorded_order_terminals[client_order_id] = params
        if client_order_id not in self._requested_cancel_terminal_held_cids:
            logger.critical(
                f"[{exchange_name}] order_terminal for confirmed terminal of {client_order_id} "
                f"(exchange {params.get('exchange_order_id')}) not recorded; held for the "
                f"reconciliation retry, which a restart loses"
            )

    async def _order_terminal_metadata(
        self,
        client_order_id: str,
        holder: PendingOrderState | None,
        exchange_name: OrderExchange,
        fallback_instrument: str,
    ) -> tuple[str, str | None]:
        """Return the instrument and strategy tag of an order's terminal evidence.

        The tracked request is canonical only while ``pending_orders``
        still maps the client order id to ``holder``, which the caller has
        locked, and the request carries original submission metadata. A
        recovered request has no strategy tag, so its terminal must use the
        durable command's ``shard_key``. Untracked orders also use that key.
        Without a command, the fallback instrument is used without a tag.

        Args:
            client_order_id: Target order's client order id.
            holder: Tracked entry whose ``fill_lock`` the caller holds, or ``None``.
            exchange_name: Executor exchange, scoping the command lookup.
            fallback_instrument: Instrument to use when no command exists.

        Returns:
            The instrument and the strategy tag, ``None`` when absent.
        """
        if holder is not None and self.pending_orders.get(client_order_id) is holder:
            if not holder.recovered:
                return holder.request.instrument, holder.request.strategy_tag
            fallback_instrument = holder.request.instrument
        command = None
        if isinstance(self.repository, SQLAlchemyRepository):
            command = await self.repository.get_active_create_command_by_client_order_id(
                client_order_id, exchange_name
            )
        parsed = parse_shard_key(command["shard_key"]) if command is not None else None
        if parsed is None:
            logger.warning(
                f"[{exchange_name}] No create or submit command for {client_order_id}: "
                f"order_terminal recorded without a strategy tag"
            )
            return fallback_instrument, None
        _, instrument, _, _, strategy_tag = parsed
        return instrument, strategy_tag

    async def _record_order_terminal_once(self, params: RecordVenueEventParams) -> bool:
        """Write ``order_terminal`` evidence through the record-once repository path.

        Every writer of an order's terminal evidence uses this method, so
        several executors, a stream terminal and a retry never add a second
        terminal. A higher cumulative can still add a quantity observation.
        Repository errors propagate to the caller for retry.

        Args:
            params: The ``order_terminal`` event to record.

        Returns:
            ``True`` when this call inserted the row; ``False`` when the
            order already had one, when the repository keeps no venue
            events, or when the identifiers are incomplete.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return False
        row = self._venue_event_row(params)
        if row is None:
            return False
        return await self.repository.insert_order_terminal_once(row)

    async def _retry_unrecorded_order_terminals(self) -> None:
        """Retry the confirmed terminals that could not be recorded inline.

        Never takes ``fill_lock``. An existing terminal suffices only for
        entries without a quantity. Retry quantified observations through
        the serialized writer so a higher cumulative survives a restart.
        Missing metadata is resolved from the durable command. On a SQL
        repository, incomplete or empty required identifiers skip the insert,
        drop the entry, and emit the WARN drop metric. Otherwise the
        record-once insert runs and drops the entry once it returns, keeping
        the entry for the next cycle when the probe, lookup, or insert raises.
        An entry that a concurrent enqueue evicted from the full map while an
        earlier entry was awaited is skipped; the eviction has already logged it.
        """
        exchange_name = self._get_exchange_name()
        for client_order_id in tuple(self._unrecorded_order_terminals):
            params = self._unrecorded_order_terminals.get(client_order_id)
            if params is None:
                continue
            try:
                if (
                    params.get("cum_fill_size") is None
                    and isinstance(self.repository, SQLAlchemyRepository)
                    and await self.repository.has_venue_event(
                        self._delivery_identity(client_order_id), "order_terminal"
                    )
                ):
                    self._clear_recorded_order_terminal(client_order_id)
                    continue
                if "strategy_tag" not in params:
                    instrument, strategy_tag = await self._order_terminal_metadata(
                        client_order_id, None, exchange_name, params.get("instrument") or ""
                    )
                    params = params.copy()
                    params["instrument"] = instrument
                    params["strategy_tag"] = strategy_tag
                if isinstance(
                    self.repository, SQLAlchemyRepository
                ) and not self._order_terminal_identifiers_complete(params):
                    self._unrecorded_order_terminals.pop(client_order_id, None)
                    self._record_unrecorded_order_terminal_drop(
                        client_order_id,
                        params,
                        exchange_name,
                        "incomplete terminal identifiers",
                    )
                    continue
                await self._record_order_terminal_once(params)
            except Exception:
                if client_order_id not in self._requested_cancel_terminal_held_cids:
                    logger.warning(
                        f"[{exchange_name}] Recon: order_terminal for {client_order_id} still "
                        f"not recorded — retrying next cycle"
                    )
                continue
            self._clear_recorded_order_terminal(client_order_id)

    async def _process_replace(self, replace: OrderReplaceData) -> None:
        """Reject an order-replace request (replace is not implemented).

        No exchange client implements atomic replace here; the request
        is logged and answered with a REJECTED replace event so the
        caller can fall back to an explicit cancel + new order flow.

        Args:
            replace: Replace request data containing new order parameters.
        """
        exchange_name = self._get_exchange_name()
        logger.warning(
            f"[{exchange_name}] Order replace not yet implemented for {replace.exchange_order_id}. "
            f"Consider cancel + new order workflow."
        )
        await self._publish_replace_event(replace, OrderEventEnum.REJECTED)

    def _resolve_cancel_attribution(
        self, cancel: OrderCancelData, holder: PendingOrderState | None = None
    ) -> tuple[str, str | None, str | None]:
        """Resolve wallet, operator, and user attribution for a cancel event.

        Prefers explicit attribution on the cancel command. Falls back to
        the tracked (or just-closed) pending submit request only for missing
        scope so a personal-scope cancel never inherits an unrelated operator id.

        Args:
            cancel: Original cancel request.
            holder: Optional locked or just-popped pending order state.

        Returns:
            Tuple of ``(wallet_public_id, operator_public_id, user_public_id)``.
        """
        pending = holder or self.pending_orders.get(cancel.client_order_id)
        if pending is None:
            mapped_cid = self.client_by_exchange.get(cancel.exchange_order_id)
            if mapped_cid is not None:
                pending = self.pending_orders.get(mapped_cid)
        request = pending.request if pending is not None else None
        wallet_public_id = cancel.wallet_public_id or (
            request.wallet_public_id if request is not None else ""
        )
        if cancel.user_public_id or cancel.operator_public_id:
            return wallet_public_id, cancel.operator_public_id, cancel.user_public_id
        if request is not None:
            return wallet_public_id, request.operator_public_id, request.user_public_id
        return wallet_public_id, None, None

    async def _publish_cancel_event(
        self,
        cancel: OrderCancelData,
        event: CancelEventType,
        *,
        reason: str | None = None,
        cumulative_filled_quantity: float | None = None,
        holder: PendingOrderState | None = None,
    ) -> bool:
        """Publish a confirmed, rejected, or unresolved cancel outcome.

        Uses lightweight OrderEventData since cancel commands do not carry
        full order details (side/order_type are not needed). Preserves
        wallet, operator, and user attribution from the cancel command
        (falling back to the tracked pending submit request when absent)
        so downstream alert rules and scope checks route to the right
        recipients.

        Args:
            cancel: Original cancel request.
            event: Cancel outcome event type.
            reason: Optional diagnostic reason (for example why an
                ambiguous cancel could not be confirmed).
            cumulative_filled_quantity: Gross venue fill when reported.
            holder: Optional pending order state captured before map cleanup.

        Returns:
            Whether the terminal reached the publisher.
        """
        if not self.msg_publisher or not self.running:
            return False
        exchange_name = self._get_exchange_name()
        wallet_public_id, operator_public_id, user_public_id = self._resolve_cancel_attribution(
            cancel, holder=holder
        )
        now = datetime.now(UTC)
        try:
            topic = order_event_topic(exchange_name, cancel.instrument, event)
            order_event = OrderEventData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(topic),
                exchange_order_id=cancel.exchange_order_id,
                client_order_id=cancel.client_order_id,
                exchange=exchange_name,
                instrument=cancel.instrument,
                event=event,
                reason=reason,
                cumulative_filled_quantity=cumulative_filled_quantity,
                wallet_public_id=wallet_public_id,
                operator_public_id=operator_public_id,
                user_public_id=user_public_id,
            )
            await self.msg_publisher.send(topic, order_event)
            logger.info(
                f"[{exchange_name}] Published cancel event: {cancel.exchange_order_id} - {event}"
            )
        except Exception as e:
            logger.error(f"[{exchange_name}] Error publishing cancel event: {e}")
            return False
        return True

    async def _publish_stream_terminal_event(
        self,
        params: RecordVenueEventParams,
        instrument: str,
        pending: PendingOrderState | None,
    ) -> bool:
        """Publish a bus terminal for a venue-stream cancel/expiry.

        Historically a terminal arriving on the EXECUTION STREAM
        (venue-initiated cancel, TIF expiry, the paper simulator's
        unpriceable-market cancel) updated the order row and dropped
        correlation WITHOUT any bus event — the engine's in-flight
        guard then starved until the lazy 60s valve, dropping every
        interim signal for the instrument (incident 2026-07-10 #2).
        An :class:`OrderEventData` publishes that terminal to the trader
        and plans promptly. A reported live cumulative lets the engine
        hold signal admission until the fills are booked while paired
        and plan terminal transitions proceed.

        The durable ``order_terminal`` venue event is written before
        publishing. If publishing fails, the engine uses its in-flight
        timeout and startup recovery can reread durable terminal evidence.
        Missing fills and unfinished order-row projection keep correlation
        for reconciliation regardless of the send outcome.

        Args:
            params: Recorded terminal status and order identifiers.
            instrument: Native venue symbol for the topic.
            pending: Tracked order state, when still correlated —
                supplies wallet/operator/user attribution copied onto
                the event (recon-synthetic terminals may lack it).

        Returns:
            True when the send completed successfully.
        """
        event: StreamTerminalEventType = (
            OrderEventEnum.CANCELLED if params["status"] == "canceled" else OrderEventEnum.EXPIRED
        )
        exchange_name = cast(OrderExchange, params["exchange_name"])
        client_order_id = cast(str, params["client_order_id"])
        if not self.msg_publisher or not self.running:
            logger.warning(
                f"[{exchange_name}] Stream terminal {event} for {client_order_id} "
                "NOT published (publisher unavailable); engine guard falls back "
                "to the in-flight timeout valve"
            )
            return False
        now = datetime.now(UTC)
        request = pending.request if pending is not None else None
        raw_cum = params.get("cum_fill_size")
        journaled = pending is not None and await self._is_journaled(pending, exchange_name)
        published_cum = (
            float(raw_cum)
            if exchange_name != ExchangeEnum.PAPER and not journaled and is_positive_finite(raw_cum)
            else None
        )
        try:
            topic = order_event_topic(exchange_name, instrument, event)
            payload = OrderEventData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(topic),
                exchange_order_id=cast(str, params["exchange_order_id"]),
                client_order_id=client_order_id,
                exchange=exchange_name,
                instrument=instrument,
                event=event,
                cumulative_filled_quantity=published_cum,
                wallet_public_id=request.wallet_public_id if request is not None else "",
                operator_public_id=request.operator_public_id if request is not None else None,
                user_public_id=request.user_public_id if request is not None else None,
            )
            await self.msg_publisher.send(topic, payload)
            logger.info(
                f"[{exchange_name}] Published stream terminal event: {client_order_id} - {event}"
            )
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] Failed to publish stream terminal {event} for "
                f"{client_order_id}: {e}; engine guard falls back to the "
                "in-flight timeout valve"
            )
            return False
        return True

    async def _publish_replace_event(
        self, replace: OrderReplaceData, event: ReplaceEventType
    ) -> None:
        """Publish replace event to orders.events.*.*.replaced or rejected.

        Uses lightweight OrderEventData since replace commands do not carry
        full order details (only identifiers and new values).

        Args:
            replace: Original replace request.
            event: Event type (must be 'replaced' or 'rejected').
        """
        if not self.msg_publisher or not self.running:
            return
        exchange_name = self._get_exchange_name()
        now = datetime.now(UTC)
        try:
            topic = order_event_topic(exchange_name, replace.instrument, event)
            order_event = OrderEventData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(topic),
                exchange_order_id=replace.exchange_order_id,
                client_order_id=replace.client_order_id,
                exchange=exchange_name,
                instrument=replace.instrument,
                event=event,
            )
            await self.msg_publisher.send(topic, order_event)
            logger.info(
                f"[{exchange_name}] Published replace event: {replace.exchange_order_id} - {event}"
            )
        except Exception as e:
            logger.error(f"[{exchange_name}] Error publishing replace event: {e}")

    async def _hold_duplicate_or_inconsistent_submit(self, order: OrderRequestData) -> bool:
        """Honor existing venue evidence before requiring proof for a new CREATE."""
        if await self._is_duplicate_submit(order):
            return True
        if await self._refuse_inconsistent_command_material(order):
            return True
        try:
            await self._require_dispatch_guard(order)
        except (DispatchGuardUnavailableError, DispatchRejectedError) as exc:
            logger.critical("CREATE {} held before dispatch: {}", order.client_order_id, exc)
            return True
        return False

    @staticmethod
    async def _read_submit_proof(read: Callable[[], Awaitable[None]]) -> None:
        """Repeat a failed storage read once, before any wallet claim or network send.

        A missing, conflicting or already resolved order is a completed read.
        Only a storage failure with its underlying exception gets a fresh read.
        """
        try:
            await read()
            return
        except TradeCommandMaterialUnavailableError as exc:
            if exc.__cause__ is None or exc.reason not in {
                "durable_request_proof_unavailable",
                "history_or_dispatch_barrier_unavailable",
            }:
                raise
        except DispatchGuardUnavailableError as exc:
            if exc.__cause__ is None or isinstance(exc, DispatchAlreadyDeliveredError):
                raise
        await asyncio.sleep(_SUBMIT_PROOF_RETRY_DELAY_S)
        await read()

    async def _require_dispatch_guard(self, order: OrderRequestData) -> None:
        """Block a live replay or an unguarded legacy CREATE before any venue action."""
        exchange = self._get_exchange_name()
        if exchange != ExchangeEnum.PAPER:
            repository = self._require_repository()
            key = GuardKey(self.wallet_public_id, exchange, order.client_order_id)
            await self._read_submit_proof(
                lambda: require_dispatch_guard(
                    repository, key, order.instrument, order.side, order.quantity
                )
            )

    async def _require_consistent_command_material(self, order: OrderRequestData) -> None:
        """Require durable intent proof for every execution venue and storage backend."""
        try:
            repository = self._require_repository()
        except Exception as exc:
            raise TradeCommandMaterialUnavailableError(
                None, "durable_execution_repository_unavailable"
            ) from exc
        await self._read_submit_proof(
            lambda: require_consistent_execution_command(
                repository, order, self.wallet_public_id, self._get_exchange_name()
            )
        )

    async def _refuse_inconsistent_command_material(self, order: OrderRequestData) -> bool:
        """Consume an unproven request before any staleness, status or CREATE side effect."""
        try:
            await self._require_consistent_command_material(order)
        except TradeCommandMaterialUnavailableError as exc:
            logger.critical(
                "[{}] CREATE held before dispatch because durable request material is unproven: {}",
                self._get_exchange_name(),
                exc,
            )
            return True
        return False

    def _order_resolution_store(self) -> OrderResolutionStore | None:
        """Return the durable order-resolution store, or None without a SQL repository."""
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return None
        return OrderResolutionStore(repository)

    async def _record_refusal_before_send(self, order: OrderRequestData, reason: str) -> None:
        """Record durably that a live order was refused before any venue send.

        The coordinator's proof treats the refusal as terminal only while no
        venue event and no dispatch marker exists for the order. A failed
        write leaves the order guarded, which fails closed.
        """
        store = self._order_resolution_store()
        wallet_public_id = order.wallet_public_id or self.wallet_public_id
        if store is None or order.mode != ExecutionModeEnum.LIVE or not wallet_public_id:
            return
        key = GuardKey(wallet_public_id, self._get_exchange_name(), order.client_order_id)
        try:
            await store.refuse_before_send(key, reason, datetime.now(UTC))
        except Exception:
            logger.exception(
                "Refusal before send for {} could not be recorded; its guard stays open",
                order.client_order_id,
            )

    async def _park_for_recovery_review(self, order: OrderRow, reason: str) -> bool:
        """Hold the order-resolution guard of an order that recovery could not restore.

        Until an owner reset, the coordinator refuses new exposure on the
        order's wallet and instrument. A failed write is logged at CRITICAL and
        returns False so callers keep the order in the retry set until the
        durable guard commits.

        Args:
            order: Active DB order row requiring operator review.
            reason: Human-readable reason stored on the hold fact.

        Returns:
            True when the durable guard committed (or no guard store applies);
            False when writing the durable guard failed.
        """
        store = self._order_resolution_store()
        if store is None:
            return True
        try:
            row = guard_row_for_order(order)
            if row is not None:
                await store.park_for_review(row, reason, datetime.now(UTC))
            return True
        except Exception:
            logger.opt(exception=True).critical(
                "Order {} needs recovery review but its guard could not be held",
                order.get("client_order_id"),
            )
            return False

    async def _execute_live_order(self, order: OrderRequestData) -> str:
        """Execute an order on the exchange and return the exchange order ID.

        Exceptions PROPAGATE to the caller: the previous
        blanket except-return-None coerced every failure — including
        ambiguous network failures where the order may have executed —
        into the definitive-reject path. A missing snapshot or falsy
        venue id is equally placement-unproven: a successful venue
        response without a usable identity cannot prove refusal. The order
        probably exists, so it raises ``AmbiguousOrderSubmitError`` like a
        lost answer, and the lookups wait until the venue must list it.

        Args:
            order: Order request data containing order details.

        Returns:
            Exchange order ID if accepted.

        Raises:
            ValueError: If Snapper has not integrated this product's accounting.
            TradeCommandMaterialUnavailableError: If immutable intent proof is unavailable.
            AmbiguousOrderSubmitError: If the venue call failed in a way
                where the order MAY exist on the venue.
            Exception: Any other submit failure (definitive reject).
        """
        exchange_name = self._get_exchange_name()
        refusal = product_execution_refusal(order.instrument, exchange_name)
        if refusal is not None:
            raise ValueError(f"{refusal.error_code}: {refusal.message}")
        await self._require_consistent_command_material(order)
        await self._require_dispatch_guard(order)
        order_request = _exchange_order_request_from_core(order, self.wallet_public_id)
        order_request.enforce_notional_bound = exchange_name == ExchangeEnum.KRAKEN
        order_request.prefer_quote_fee = _closes_in_quote_fees(order, exchange_name)
        is_oneshot = False
        repository = self.repository
        if isinstance(repository, SQLAlchemyRepository):
            version = self.loaded_credential_revision()
            loaded = None if version is None else (version.public_id, version.timestamp)
            try:
                is_oneshot = await require_unrotated_submit(
                    repository,
                    order.client_order_id,
                    loaded,
                    wallet_public_id=self.wallet_public_id,
                    exchange=exchange_name,
                )
            except OneshotCredentialRotationError, TradeCommandMaterialUnavailableError:
                raise
            except Exception as exc:
                raise TradeCommandMaterialUnavailableError(
                    None, "oneshot_journal_unavailable"
                ) from exc
            order_request.prefer_quote_fee = is_oneshot or order_request.prefer_quote_fee
            order_request.preserve_limit_price = (
                is_oneshot and order_request.side is OrderSideEnum.BUY
            )
        pending = self.pending_orders.get(order.client_order_id)
        if pending is not None:
            pending.oneshot = is_oneshot
        exchange_client = self._require_exchange_client()
        final_exemption = await self._require_final_live_notional(order, exchange_name)
        await self._require_live_halt_clear(order, exchange_name)
        if exchange_name != ExchangeEnum.KRAKEN and isinstance(
            final_exemption, PendingCapExemption
        ):
            await commit_pending_exemption(self._require_repository(), final_exemption)
        try:
            result = await self._place_wallet_checked_order(exchange_client, order_request)
        except OrderLimitPriceUnconfirmedError as price_error:
            await self._record_unconfirmed_limit(order_request, price_error)
            raise
        if result is None or not _is_usable_venue_order_id(result.id):
            raise AmbiguousOrderSubmitError(
                client_order_id=order.client_order_id,
                instrument=order.instrument,
                message=(
                    f"{exchange_name} answered the submit without a usable exchange order id "
                    f"({None if result is None else result.id!r}; order may exist)"
                ),
            )
        exchange_order_id = result.id
        pending = self.pending_orders.get(order.client_order_id)
        if pending is not None:
            pending.exchange_order_id = exchange_order_id
            pending.db_order_id = result.db_order_id
            pending.order_public_id = result.db_order_public_id
        logger.info(
            f"[{exchange_name}] ExchangeOrderSnapshot submitted: {order.client_order_id} -> "
            f"{exchange_order_id}, waiting for execution via WebSocket"
        )
        return exchange_order_id

    async def _place_wallet_checked_order(
        self, client: ExchangeClientBase, request: ExchangeOrderRequest
    ) -> ExchangeOrderSnapshot:
        """Block Kraken placement until a matching wallet reservation is claimed."""
        if self._get_exchange_name() != ExchangeEnum.KRAKEN:
            return await client.create_order(request)
        admission = self._kraken_wallet_admission(client)
        if admission is None:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
        try:
            return await admission.submit(request)
        except LiveWalletSubmitAlreadyStartedError as exc:
            raise TradeCommandMaterialUnavailableError(None, str(exc)) from exc

    def _kraken_wallet_admission(
        self, client: ExchangeClientBase | None
    ) -> KrakenWalletAdmission | None:
        """Bind wallet evidence to this executor's selected client and actual credential."""
        repository = self.repository
        credential = self.loaded_credential_revision()
        if not isinstance(client, KrakenExchangeClient) or not isinstance(
            repository, SQLAlchemyRepository
        ):
            return None
        if credential is None or credential.wallet_public_id != self.wallet_public_id:
            self._schedule_wallet_safety_page(WalletSafetyIssue())
            return None

        return KrakenWalletAdmission(
            repository,
            client,
            credential,
            self._schedule_wallet_safety_page,
            pending_order_ids=self._pending_kraken_order_ids,
            dispatch_ttl_s=self._resolve_dispatch_ttl(),
        )

    def _schedule_wallet_safety_page(self, issue: WalletSafetyIssue) -> None:
        """Queue a safety page without waiting on the broker in the trading path."""
        if self.msg_publisher is None:
            return
        task = asyncio.create_task(self._publish_wallet_safety_page(self.msg_publisher, issue))
        self._portfolio_drift_notification_tasks.add(task)
        task.add_done_callback(self._portfolio_drift_notification_tasks.discard)

    async def _publish_wallet_safety_page(
        self, publisher: MessagePublisher, issue: WalletSafetyIssue
    ) -> None:
        """Send safety evidence to notify without allowing delivery errors into execution."""
        try:
            tracker = publisher.tracker
            revision = self.loaded_credential_revision()
            notice = LiveWalletSafetyPage(
                sequence_id=tracker.next_sequence(LIVE_WALLET_SAFETY_TOPIC),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                session_id=tracker.session_id,
                wallet_public_id=self.wallet_public_id,
                revision="missing" if revision is None else revision.timestamp.isoformat(),
                client_order_id=issue.client_id,
                unsent=issue.unsent,
            )
            await publisher.send(LIVE_WALLET_SAFETY_TOPIC, notice, flags=zmq.NOBLOCK)
        except Exception as exc:
            logger.warning("Could not publish live wallet safety alert: {}", exc)

    async def _refresh_kraken_wallet_exposure(self) -> None:
        """Publish wallet admission evidence on startup and during reconciliation."""
        try:
            admission = self._kraken_wallet_admission(self.exchange_client)
            if admission is not None:
                await admission.refresh()
        except Exception as exc:
            logger.warning("Kraken wallet exposure refresh failed: {}", exc)

    async def _record_unconfirmed_limit(
        self, request: ExchangeOrderRequest, error: OrderLimitPriceUnconfirmedError
    ) -> None:
        """Route an unproven wire price to the risk or one-shot refusal."""
        if request.enforce_notional_bound and not request.preserve_limit_price:
            raise LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED) from error
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            raise TradeCommandMaterialUnavailableError(
                None, "oneshot_limit_refusal_unavailable"
            ) from error
        try:
            committed = await refuse_unconfirmed_buy_price(
                repository,
                request.client_order_id,
                wallet_public_id=self.wallet_public_id,
                exchange=self._get_exchange_name(),
            )
        except Exception as exc:
            raise TradeCommandMaterialUnavailableError(
                None, "oneshot_limit_refusal_unavailable"
            ) from exc
        if not committed:
            raise TradeCommandMaterialUnavailableError(
                None, "oneshot_limit_refusal_no_buy"
            ) from error

    async def _publish_execution(self, topic: str, fill: ExecutionData) -> bool:
        """Send a complete fill notification to ZMQ.

        Args:
            topic: ZMQ topic for routing.
            fill: Complete ExecutionData with provenance set.

        Returns:
            True when the fill was handed to the publisher without error;
            False when the publisher is unavailable or the send raised.
            The caller's dedupe registration MUST check this — a swallowed
            send failure that still registered the exec id / advanced the
            seen cumulative would make the venue's redelivery look like a
            replay and drop the fill for good.
        """
        if not self.msg_publisher or not self.running:
            return False
        exchange_name = self._get_exchange_name()
        try:
            await self.msg_publisher.send(topic, fill)
            logger.info(
                f"[{exchange_name}] Published fill: {fill.client_order_id} - "
                f"{fill.size}@{fill.price}"
            )
        except Exception as e:
            logger.error(f"[{exchange_name}] Error publishing fill: {e}")
            return False
        return True

    async def _record_venue_event(self, params: RecordVenueEventParams) -> None:
        """Write a VenueEvent row to DB if repository supports it.

        Silent no-op if repository is not an SQLAlchemyRepository
        or is not set. Write failures are FAIL-CLOSED: the error is
        logged and RE-RAISED — durable mode requires every venue event
        persisted before the corresponding ZMQ publish, so callers must
        decide per call site whether a failed write may abort the flow
        (it must NOT for an already-accepted live order).

        Args:
            params: Event data including event_type, exchange_name, instrument,
                and optional fill/error fields.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        row = self._venue_event_row(params)
        if row is None:
            return
        try:
            await self.repository.insert_venue_event(row)
        except Exception:
            logger.error(
                f"[{row['exchange']}] FAIL-CLOSED: venue event {row['event_type']} write failed "
                f"for {row['instrument']}. Durable mode requires all events persisted."
            )
            raise

    def _venue_event_row(self, params: RecordVenueEventParams) -> VenueEventInsertRow | None:
        """Build the durable venue event row for ``params``.

        Shared by :meth:`_record_venue_event` and
        :meth:`_record_order_terminal_once`, so both compute the mode, the
        shard key and the provenance identically. Building the row draws
        the shard's next sequence number.

        Args:
            params: Event data including event_type, exchange_name, instrument,
                and optional fill/error fields.

        Returns:
            The insert row, or ``None`` (logged) when a required identifier
            is missing.
        """
        event_type = params.get("event_type")
        exchange_name = params.get("exchange_name")
        instrument = params.get("instrument")
        if event_type is None or exchange_name is None or instrument is None:
            logger.error("Venue event params missing required identifiers: {}", params)
            return None
        mode = (
            ExecutionModeEnum.PAPER
            if exchange_name == ExchangeEnum.PAPER
            else ExecutionModeEnum.LIVE
        )
        shard_key = compute_shard_key(
            instrument=instrument,
            exchange=cast(OrderExchange, exchange_name),
            mode=mode,
            wallet_public_id=self.wallet_public_id,
            strategy_tag=params.get("strategy_tag"),
        )
        now = datetime.now(UTC)
        return {
            "event_type": event_type,
            "shard_key": shard_key,
            "wallet_public_id": self.wallet_public_id,
            "exchange": exchange_name,
            "instrument": instrument,
            "mode": mode,
            "received_at": now,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence(f"venue.{shard_key}"),
            "timestamp": now,
            "exchange_order_id": params.get("exchange_order_id"),
            "client_order_id": params.get("client_order_id"),
            "side": params.get("side"),
            "status": params.get("status"),
            "fill_price": params.get("fill_price"),
            "fill_size": params.get("fill_size"),
            "cum_fill_size": params.get("cum_fill_size"),
            "fee": params.get("fee"),
            "fee_asset": params.get("fee_asset"),
            "exec_id": params.get("exec_id"),
            "trade_id": params.get("trade_id"),
            "error": params.get("error"),
            "venue_timestamp": params.get("venue_timestamp"),
            "payload_json": params.get("payload_json"),
            "liquidity_role": params.get("liquidity_role") or "unknown",
        }

    async def _reconciliation_handler(self) -> None:
        """Periodic exchange API reconciliation.

        Compares exchange order state with local pending orders.
        Detects fill gaps and disappeared orders. Logs balance mismatches.
        Uses existing execution flow for corrective fills.
        """
        interval = 60.0
        exchange_name = self._get_exchange_name()
        while self.running:
            await asyncio.sleep(interval)
            try:
                if await self._reconcile_with_exchange():
                    self._venue_recon_failure_count = 0
                    self._venue_recon_success_streak += 1
                    self._last_venue_recon_error = ""
                else:
                    self._venue_recon_success_streak = 0
                    if self._venue_recon_failure_count < _VENUE_RECON_FAILURE_HALT_THRESHOLD:
                        self._venue_recon_failure_count = 0
                self._task_last_pass["reconciliation"] = time.monotonic()
            except TimeoutError as exc:
                self._record_venue_recon_failure(exc)
                logger.error(
                    f"[{exchange_name}] Reconciliation cycle exceeded "
                    f"{_RECON_CYCLE_TIMEOUT_S:.0f}s and was cancelled (wedged venue "
                    f"call?) - lock released, retrying next cycle"
                )
            except httpx.HTTPError as exc:
                self._record_venue_recon_failure(exc)
                logger.warning(
                    "[{}] Reconciliation cycle transient HTTP error — will retry on next cycle: {}",
                    exchange_name,
                    exc,
                )
            except Exception as exc:
                self._record_venue_recon_failure(exc)
                logger.exception(f"[{exchange_name}] Reconciliation cycle failed")

    def _record_venue_recon_failure(self, exc: BaseException) -> None:
        """Record a venue REST reconciliation failure for heartbeat consumers."""
        self._venue_recon_failure_count += 1
        self._venue_recon_success_streak = 0
        self._last_venue_recon_error = str(exc) or exc.__class__.__name__

    def _record_portfolio_reconciliation_failure(self, exc: BaseException) -> None:
        """Record an observer-side portfolio failure without affecting order healing."""
        self._portfolio_reconciliation_failure_count += 1
        self._last_portfolio_reconciliation_error = str(exc) or exc.__class__.__name__

    async def _cancel_and_drain_account_observer(self) -> None:
        """Cancel and await every tracked account-observer supervisor."""
        while self._account_observer_tasks:
            tasks = tuple(self._account_observer_tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._account_observer_tasks.difference_update(tasks)

    async def _close_and_drain_portfolio_reconciliation(self) -> None:
        """Close dispatch and drain every observer-owned post-commit task."""
        self._portfolio_reconciliation_dispatch_open = False
        while self._portfolio_reconciliation_tasks or self._portfolio_drift_notification_tasks:
            reconciliation_tasks = tuple(self._portfolio_reconciliation_tasks.items())
            notification_tasks = tuple(self._portfolio_drift_notification_tasks)
            tasks = tuple(task for _, task in reconciliation_tasks) + notification_tasks
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for key, task in reconciliation_tasks:
                if self._portfolio_reconciliation_tasks.get(key) is task:
                    self._portfolio_reconciliation_tasks.pop(key, None)
            self._portfolio_drift_notification_tasks.difference_update(notification_tasks)
        pending_evidence = tuple(self._spot_precision_evidence_pending_latest.items())
        self._spot_precision_evidence_pending_latest.clear()
        active_evidence_tasks = tuple(self._spot_precision_evidence_tasks)
        pending_attempts = tuple(
            asyncio.create_task(
                self._attempt_walutomat_balance_precision(exchange, work),
                name=f"spot-balance-precision-drain:{exchange}",
            )
            for exchange, work in pending_evidence
        )
        evidence_tasks = active_evidence_tasks + pending_attempts
        if evidence_tasks:
            _, unfinished_tasks = await asyncio.wait(
                evidence_tasks,
                timeout=_SPOT_PRECISION_EVIDENCE_TIMEOUT_S,
            )
            for task in unfinished_tasks:
                task.cancel()
            await asyncio.gather(*evidence_tasks, return_exceptions=True)
            self._spot_precision_evidence_tasks.difference_update(active_evidence_tasks)
        self._spot_precision_evidence_active_tasks.clear()
        self._spot_precision_evidence_in_flight.clear()
        while self._account_state_invalidation_tasks:
            invalidation_tasks = tuple(self._account_state_invalidation_tasks)
            for task in invalidation_tasks:
                task.cancel()
            await asyncio.gather(*invalidation_tasks, return_exceptions=True)
            self._account_state_invalidation_tasks.difference_update(invalidation_tasks)

    def _portfolio_reconciliation_task_done(
        self,
        key: _PortfolioReconciliationKey,
        task: asyncio.Task[None],
    ) -> None:
        """Retrieve one task outcome and remove only its exact tracked instance."""
        if self._portfolio_reconciliation_tasks.get(key) is task:
            self._portfolio_reconciliation_tasks.pop(key, None)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            self._record_portfolio_reconciliation_failure(error)
            logger.error(
                "[{}] portfolio reconciliation task escaped containment: {}",
                key[1],
                error,
            )

    def _schedule_portfolio_reconciliation(
        self,
        *,
        state_id: int,
        attempt: VenueAccountAttemptRow,
        position_capability: CapabilityStatus,
        boundary: SpotReplayBoundaryCapture | None,
        cursor_capture: _SpotAnchorCursorCapture | None,
        history_capture: SpotHistoryRangeCapture | None,
    ) -> None:
        """Schedule one live snapshot evaluation without delaying its observer."""
        try:
            if attempt["mode"] != "live" or not self._portfolio_reconciliation_dispatch_open:
                return
            key: _PortfolioReconciliationKey = (
                attempt["wallet_public_id"],
                attempt["exchange"],
                attempt["mode"],
                attempt["session_id"],
                attempt["sequence_id"],
            )
            existing = self._portfolio_reconciliation_tasks.get(key)
            if existing is not None and not existing.done():
                return
            work = _PortfolioReconciliationWork(
                state_id=state_id,
                identity=key,
                position_capability=position_capability,
                boundary=boundary,
                cursor_capture=cursor_capture,
                history_capture=history_capture,
            )
            runner = self._run_portfolio_reconciliation(work)
            try:
                task = asyncio.create_task(
                    runner,
                    name=(f"portfolio-reconciliation:{key[0]}:{key[1]}:{key[2]}:{key[3]}:{key[4]}"),
                )
            except Exception:
                runner.close()
                raise
            self._portfolio_reconciliation_tasks[key] = task
            task.add_done_callback(
                lambda completed: self._portfolio_reconciliation_task_done(key, completed)
            )
        except Exception as exc:
            self._record_portfolio_reconciliation_failure(exc)
            logger.exception(
                f"[{attempt.get('exchange', 'unknown')}] "
                f"portfolio reconciliation scheduling failed: {exc}"
            )

    def _schedule_portfolio_drift_notification(
        self,
        evaluation: PortfolioReconciliationEvaluationRow,
    ) -> None:
        """Start isolated post-commit drift lifecycle publication.

        Args:
            evaluation: The exact evaluation whose reconciliation transaction
                has already committed.
        """
        runner = self._publish_portfolio_drift_notification(evaluation)
        try:
            task = asyncio.create_task(
                runner,
                name=(
                    "portfolio-drift-notify:"
                    f"{evaluation['wallet_public_id']}:{evaluation['exchange']}:"
                    f"{evaluation['session_id']}:{evaluation['sequence_id']}"
                ),
            )
        except Exception as exc:
            runner.close()
            logger.warning(
                "portfolio drift notification scheduling failed: {}",
                exc,
            )
            return
        self._portfolio_drift_notification_tasks.add(task)
        task.add_done_callback(self._portfolio_drift_notification_tasks.discard)

    async def _publish_portfolio_drift_notification(
        self,
        evaluation: PortfolioReconciliationEvaluationRow,
    ) -> None:
        """Publish one committed open or resolved transition without blocking.

        The exact evaluation tuple is looked up only after the reconciliation
        transaction commits. Missing, continued-open, and non-drift results are
        silent. Every lookup, schema, and non-blocking ZMQ failure is contained
        here so notification delivery can never alter reconciliation, order,
        position, or trading state.

        Args:
            evaluation: The committed reconciliation evaluation provenance.
        """
        try:
            repository = self._require_sqlalchemy_repository()
            transition = await repository.get_portfolio_drift_episode_transition(
                evaluation["wallet_public_id"],
                evaluation["exchange"],
                evaluation["mode"],
                evaluation["session_id"],
                evaluation["sequence_id"],
            )
            if transition is None or transition["mode"] != "live":
                return
            lifecycle: Literal["opened", "resolved"]
            closed_at: datetime | None
            resolution_reason: Literal["matched"] | None
            if transition["status"] == "open":
                if (
                    transition["latest_full_mismatch_count"] != 3
                    or transition["trigger_observation_id"] != transition["last_observation_id"]
                ):
                    return
                lifecycle = "opened"
                closed_at = None
                resolution_reason = None
            elif transition["status"] == "resolved":
                if transition["closed_at"] is None or transition["resolution_reason"] != "matched":
                    return
                lifecycle = "resolved"
                closed_at = transition["closed_at"]
                resolution_reason = "matched"
            else:
                return
            publisher = self.msg_publisher
            if publisher is None:
                return
            now = datetime.now(UTC)
            tracker = publisher.tracker
            event = PortfolioDriftEpisodeEventData(
                sequence_id=tracker.next_sequence(_PORTFOLIO_DRIFT_EPISODE_TOPIC),
                public_id=str(uuid7()),
                timestamp=now,
                session_id=tracker.session_id,
                wallet_public_id=transition["wallet_public_id"],
                exchange=transition["exchange"],
                mode="live",
                episode_public_id=transition["public_id"],
                lifecycle=lifecycle,
                opened_at=transition["opened_at"],
                closed_at=closed_at,
                mismatch_count=transition["latest_full_mismatch_count"],
                resolution_reason=resolution_reason,
            )
            await publisher.send(
                _PORTFOLIO_DRIFT_EPISODE_TOPIC,
                event,
                flags=zmq.NOBLOCK,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "portfolio drift notification failed after reconciliation commit: {}",
                exc,
            )

    async def _publish_account_state_changed(
        self,
        *,
        wallet_public_id: str,
        exchange: OrderExchange,
        mode: ExecutionMode,
        kind: Literal["snapshot", "reconciliation"],
    ) -> None:
        """Publish a thin invalidation frame after durable account-state commit.

        Account views remain REST-built, read-time fail-closed projections. This
        frame carries only the committed identity needed to prompt active clients
        to refetch. Missing publishers and ordinary publish failures are contained
        so auxiliary WebSocket fanout can never replace the durable observer or
        reconciliation result.

        Args:
            wallet_public_id: Wallet whose account truth changed.
            exchange: Venue whose durable state changed.
            mode: Account execution mode.
            kind: Durable write that triggered the invalidation.
        """
        publisher = self.msg_publisher
        if publisher is None:
            return
        topic = f"{_PORTFOLIO_ACCOUNTS_TOPIC_PREFIX}{wallet_public_id}"
        try:
            tracker = publisher.tracker
            event = AccountStateChangedEventData(
                sequence_id=tracker.next_sequence(topic),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                session_id=tracker.session_id,
                wallet_public_id=wallet_public_id,
                exchange=exchange,
                mode=mode,
                kind=kind,
            )
            await publisher.send(topic, event, flags=zmq.NOBLOCK)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "account state invalidation failed after {} commit: {}",
                kind,
                exc,
            )

    def _schedule_account_state_changed(
        self,
        *,
        wallet_public_id: str,
        exchange: OrderExchange,
        mode: ExecutionMode,
        kind: Literal["snapshot", "reconciliation"],
    ) -> None:
        """Start one owned best-effort invalidation after required work is safe.

        Args:
            wallet_public_id: Wallet whose account truth changed.
            exchange: Venue whose durable state changed.
            mode: Account execution mode.
            kind: Durable write that triggered the invalidation.
        """
        runner = self._publish_account_state_changed(
            wallet_public_id=wallet_public_id,
            exchange=exchange,
            mode=mode,
            kind=kind,
        )
        try:
            task = asyncio.create_task(
                runner,
                name=(f"account-state-invalidation:{wallet_public_id}:{exchange}:{kind}"),
            )
        except Exception as exc:
            runner.close()
            logger.warning(
                "account state invalidation scheduling failed after {} commit: {}",
                kind,
                exc,
            )
            return
        self._account_state_invalidation_tasks.add(task)
        task.add_done_callback(self._account_state_invalidation_tasks.discard)

    @staticmethod
    def _retained_walutomat_raw_balances(balances_json: str) -> list[NativeBalanceEntry]:
        """Rebuild every venue-raw row from a committed attempt payload."""
        payload = cast(list[dict[str, JsonValue]], json.loads(balances_json))
        entries: list[NativeBalanceEntry] = []
        for item in payload:
            if item.get("numeric_provenance") != "venue_raw":
                continue
            entries.append(
                NativeBalanceEntry(
                    currency=cast(str, item["currency"]),
                    total=cast(float, item["total"]),
                    free=cast(float | None, item["free"]),
                    used=cast(float | None, item["used"]),
                    total_decimal=cast(str | None, item.get("total_decimal")),
                    free_decimal=cast(str | None, item.get("free_decimal")),
                    used_decimal=cast(str | None, item.get("used_decimal")),
                    numeric_provenance="venue_raw",
                )
            )
        return entries

    async def _persist_walutomat_balance_precision(
        self,
        repository: SQLAlchemyRepository,
        attempt: VenueAccountAttemptRow,
    ) -> None:
        """Persist authenticated raw-balance precision without affecting observation."""
        if attempt["exchange"] != ExchangeEnum.WALUTOMAT.value:
            return
        balances_json = attempt["balances_json"]
        observed_at = attempt["balance_observed_at"]
        if balances_json is None or observed_at is None:
            return
        try:
            entries = self._retained_walutomat_raw_balances(balances_json)
            candidates = derive_walutomat_precision_from_raw_balances(entries, observed_at)
        except Exception as exc:
            logger.warning(
                "Walutomat balance precision derivation failed after snapshot commit: {}",
                exc,
            )
            return
        persisted_at = datetime.now(UTC)
        for candidate in candidates:
            row = SpotAssetPrecisionEvidenceUpsertRow(
                exchange=candidate.exchange,
                asset=candidate.asset,
                balance_decimals=candidate.balance_decimals,
                balance_source=candidate.source,
                balance_version=candidate.version,
                balance_observed_at=observed_at,
                fee_decimals=candidate.fee_decimals,
                fee_source=None,
                fee_version=None,
                fee_observed_at=None,
                session_id=attempt["session_id"],
                sequence_id=attempt["sequence_id"],
                timestamp=persisted_at,
            )
            try:
                await repository.upsert_spot_asset_precision_evidence(row)
            except Exception as exc:
                logger.warning(
                    "Walutomat balance precision persistence failed after snapshot commit: {}",
                    exc,
                )

    async def _attempt_walutomat_balance_precision(
        self,
        exchange: str,
        work: _SpotPrecisionEvidenceWork,
    ) -> None:
        """Attempt one bounded best-effort balance-precision persistence."""
        repository, attempt = work
        try:
            async with asyncio.timeout(_SPOT_PRECISION_EVIDENCE_TIMEOUT_S):
                await self._persist_walutomat_balance_precision(repository, attempt)
        except TimeoutError:
            logger.warning(
                "Walutomat balance precision persistence timed out after {:.1f}s for {}",
                _SPOT_PRECISION_EVIDENCE_TIMEOUT_S,
                exchange,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "Walutomat balance precision worker failed after snapshot commit: {}",
                exc,
            )

    async def _run_walutomat_balance_precision(
        self,
        exchange: str,
        initial: _SpotPrecisionEvidenceWork,
    ) -> None:
        """Persist one exchange at a time while retaining only its latest pending state."""
        current = initial
        self._spot_precision_evidence_in_flight[exchange] = current
        try:
            while True:
                await self._attempt_walutomat_balance_precision(exchange, current)
                pending = self._spot_precision_evidence_pending_latest.get(exchange)
                if pending is None:
                    return
                self._spot_precision_evidence_in_flight[exchange] = pending
                current = self._spot_precision_evidence_pending_latest.pop(exchange)
        finally:
            if self._spot_precision_evidence_in_flight.get(exchange) is current:
                self._spot_precision_evidence_in_flight.pop(exchange, None)

    def _spot_precision_evidence_task_done(
        self,
        exchange: str,
        task: asyncio.Task[None],
    ) -> None:
        """Release exact task ownership and retrieve any escaped failure."""
        self._spot_precision_evidence_tasks.discard(task)
        if self._spot_precision_evidence_active_tasks.get(exchange) is task:
            self._spot_precision_evidence_active_tasks.pop(exchange, None)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.warning(
                "Walutomat balance precision task escaped containment: {}",
                error,
            )

    def _schedule_walutomat_balance_precision(
        self,
        repository: SQLAlchemyRepository,
        attempt: VenueAccountAttemptRow,
    ) -> None:
        """Start one owned best-effort precision write for authenticated balances."""
        if (
            attempt["exchange"] != ExchangeEnum.WALUTOMAT.value
            or attempt["balance_status"] != "observed"
            or attempt["balances_json"] is None
            or attempt["balance_observed_at"] is None
        ):
            return
        exchange = attempt["exchange"]
        work = (repository, attempt)
        existing = self._spot_precision_evidence_active_tasks.get(exchange)
        if existing is not None and not existing.done():
            self._spot_precision_evidence_pending_latest[exchange] = work
            return
        self._spot_precision_evidence_pending_latest.pop(exchange, None)
        runner = self._run_walutomat_balance_precision(exchange, work)
        try:
            task = asyncio.create_task(
                runner,
                name=f"spot-balance-precision:{attempt['wallet_public_id']}:walutomat",
            )
        except Exception as exc:
            runner.close()
            logger.warning(
                "Walutomat balance precision scheduling failed after snapshot commit: {}",
                exc,
            )
            return
        self._spot_precision_evidence_in_flight[exchange] = work
        self._spot_precision_evidence_active_tasks[exchange] = task
        self._spot_precision_evidence_tasks.add(task)
        task.add_done_callback(
            lambda completed: self._spot_precision_evidence_task_done(exchange, completed)
        )

    async def _run_portfolio_reconciliation(self, work: _PortfolioReconciliationWork) -> None:
        """Evaluate and persist one exact account-state version within a hard bound."""
        repository = self._require_sqlalchemy_repository()
        wallet_public_id, exchange, mode, session_id, sequence_id = work.identity
        try:
            async with asyncio.timeout(_PORTFOLIO_RECONCILIATION_TIMEOUT_S):
                if await repository.has_portfolio_reconciliation_evaluation(
                    wallet_public_id,
                    exchange,
                    mode,
                    session_id,
                    sequence_id,
                ):
                    return
                evaluated_at = datetime.now(UTC)
                state_row = await repository.get_venue_account_state_version(work.state_id)
                if state_row is None:
                    raise RuntimeError("venue account state version is unavailable")
                state_identity: _PortfolioReconciliationKey = (
                    state_row["wallet_public_id"],
                    state_row["exchange"],
                    state_row["mode"],
                    state_row["session_id"],
                    state_row["sequence_id"],
                )
                if state_identity != work.identity:
                    raise ValueError("venue account state version identity mismatch")
                account = build_portfolio_account_state(state_row, evaluated_at)
                method_config = await repository.get_active_portfolio_reconciliation_method_config(
                    wallet_public_id,
                    exchange,
                    mode,
                )
                evaluation = await dispatch_portfolio_reconciliation(
                    repository=repository,
                    account=account,
                    method_config=method_config,
                    position_capability=work.position_capability,
                    evaluated_at=evaluated_at,
                    boundary=work.boundary,
                    history_capture=work.history_capture,
                )
                await repository.record_portfolio_reconciliation(evaluation)
            self._schedule_portfolio_drift_notification(evaluation)
            self._schedule_account_state_changed(
                wallet_public_id=evaluation["wallet_public_id"],
                exchange=cast(OrderExchange, evaluation["exchange"]),
                mode=cast(ExecutionMode, evaluation["mode"]),
                kind="reconciliation",
            )
            await self._maybe_bootstrap_spot_anchor(work, evaluated_at)
        except asyncio.CancelledError:
            raise
        except TimeoutError as exc:
            self._record_portfolio_reconciliation_failure(exc)
            logger.error(
                f"[{exchange}] portfolio reconciliation exceeded "
                f"{_PORTFOLIO_RECONCILIATION_TIMEOUT_S:.0f}s"
            )
        except Exception as exc:
            self._record_portfolio_reconciliation_failure(exc)
            logger.exception(f"[{exchange}] portfolio reconciliation failed: {exc}")

    async def _capture_spot_anchor_cursor(
        self,
        repository: SQLAlchemyRepository,
        client: ExchangeClientBase,
        exchange: str,
        mode: str,
    ) -> _SpotAnchorCursorCapture | None:
        """Read the venue history tip ``H0`` for an unanchored account, or ``None``.

        Runs BEFORE the watermark capture so the anchor's ten-instant chain holds
        (``observed_at`` precedes the watermark's ``as_of``). Gated on the venue's
        account-history capability and on the account being unanchored, and fully
        wrapped so any failure degrades to no-bootstrap and NEVER breaks the
        balance observation.

        Args:
            repository: The durable repository.
            client: The account's exchange client.
            exchange: The account's exchange scope.
            mode: The account's mode scope.

        Returns:
            The bracketed ``H0`` tip capture, or ``None`` when no bootstrap applies.
        """
        if client.account_history_capability != CapabilityStatus.SUPPORTED:
            return None
        try:
            async with asyncio.timeout(_ACCOUNT_FETCH_TIMEOUT_S):
                existing = await repository.get_spot_reconciliation_anchor(
                    self.wallet_public_id, exchange, mode
                )
                if existing is not None:
                    return None
                requested_at = datetime.now(UTC)
                tip = await client.read_account_history_tip(_SPOT_ANCHOR_HISTORY_LIMIT)
                observed_at = datetime.now(UTC)
        except Exception as exc:
            logger.warning(f"[{exchange}] spot anchor cursor capture failed: {exc}")
            return None
        if tip is None:
            return None
        return _SpotAnchorCursorCapture(tip=tip, requested_at=requested_at, observed_at=observed_at)

    async def _capture_spot_history_tip(
        self,
        repository: SQLAlchemyRepository,
        client: ExchangeClientBase,
        exchange: str,
        mode: str,
    ) -> _SpotHistoryTipCapture | None:
        """Read the venue history tip ``H_E`` for an anchored account, or ``None``.

        The anchored inverse of ``_capture_spot_anchor_cursor``: it runs BEFORE
        the watermark capture so the certificate's tip bracket encloses the
        balance, position, witness, and fill-leg reads that follow. Gated on
        the venue's account-history capability and on the account being
        anchored with a positive integer venue cursor value, and fully wrapped
        so any failure degrades to no-evidence and NEVER breaks the balance
        observation.

        Args:
            repository: The durable repository.
            client: The account's exchange client.
            exchange: The account's exchange scope.
            mode: The account's mode scope.

        Returns:
            The anchor row with its parsed ``H_anchor`` and the observed
            ``H_E`` tip id, or ``None`` when no range capture applies.
        """
        if client.account_history_capability != CapabilityStatus.SUPPORTED:
            return None
        try:
            async with asyncio.timeout(_ACCOUNT_FETCH_TIMEOUT_S):
                anchor = await repository.get_spot_reconciliation_anchor(
                    self.wallet_public_id, exchange, mode
                )
                if anchor is None:
                    return None
                value = anchor["venue_cursor_value"]
                if not (value.isascii() and value.isdigit() and int(value) > 0):
                    logger.info(
                        f"[{exchange}] spot history capture skipped: anchor venue cursor "
                        f"value {value!r} is not a positive item id"
                    )
                    return None
                tip = await client.read_account_history_tip(_SPOT_HISTORY_TIP_LIMIT)
        except Exception as exc:
            logger.info(f"[{exchange}] spot history tip capture failed: {exc}")
            return None
        if tip is None:
            logger.info(f"[{exchange}] spot history capture skipped: tip read unavailable")
            return None
        return _SpotHistoryTipCapture(
            anchor=anchor, anchor_item_id=int(value), tip_item_id=tip.item_id
        )

    async def _capture_spot_history_range(
        self,
        repository: SQLAlchemyRepository,
        client: ExchangeClientBase,
        exchange: str,
        mode: str,
        tip_capture: _SpotHistoryTipCapture,
        boundary: SpotReplayBoundaryCapture,
        balances_json: str | None,
    ) -> SpotHistoryRangeCapture | None:
        """Gather the anchored-path certificate evidence, degrading to ``None``.

        Runs AFTER the balance and position reads and the boundary assembly so
        every read it sequences sits inside the pre-watermark tip's quiescence
        bracket: the witness rows over ``(W_anchor, W_E]``, their exec-id
        decode, the per-order lifetime fill legs (all BEFORE the confirming
        tip re-read so the bracket covers them), then the confirming tip, and
        finally the ASC range pages ``(H_anchor, H_E]``. The whole gather is
        bounded by the reconciliation envelope and fully wrapped: any failure
        or unusable read degrades to ``None`` with a named INFO reason
        (dispatch then refuses ``venue_history_unavailable``) and NEVER breaks
        the observation. A failed confirming tip read alone still delivers the
        capture — the pure certificate refuses it by name.

        Args:
            repository: The durable repository.
            client: The account's exchange client.
            exchange: The account's exchange scope.
            mode: The account's mode scope.
            tip_capture: The pre-watermark anchored tip capture.
            boundary: The validated pre-balance boundary of this cycle.
            balances_json: The current attempt's serialized balance payload.

        Returns:
            The complete range-certificate evidence, or ``None``.
        """
        anchor = tip_capture.anchor
        try:
            async with asyncio.timeout(_PORTFOLIO_RECONCILIATION_TIMEOUT_S):
                if balances_json is None:
                    logger.info(f"[{exchange}] spot history capture skipped: no balance payload")
                    return None
                venue_balances, _, venue_raw = parse_observed_balances(balances_json)
                if not venue_balances or not venue_raw:
                    logger.info(
                        f"[{exchange}] spot history capture skipped: no exact venue-raw balances"
                    )
                    return None
                witness_rows = await repository.get_spot_execution_witness_rows(
                    self.wallet_public_id,
                    exchange,
                    mode,
                    boundary.source_watermark,
                    from_watermark=anchor["source_watermark"],
                )
                parsed: list[tuple[int, str, int, bool]] = []
                for row in witness_rows:
                    row_exec_id = row["exec_id"]
                    components = (
                        client.parse_execution_exec_id(row_exec_id) if row_exec_id else None
                    )
                    if components is None:
                        logger.info(
                            f"[{exchange}] spot history capture skipped: execution at "
                            f"scope_sequence {row['scope_sequence']} has no venue-scheme "
                            f"exec id ({row_exec_id!r})"
                        )
                        return None
                    order_id, basis_units, is_terminal = components
                    parsed.append((row["scope_sequence"], order_id, basis_units, is_terminal))
                order_totals: dict[str, VenueOrderFillLegs] = {}
                for order_id in sorted({entry[1] for entry in parsed}):
                    legs = await client.read_order_fill_legs(order_id)
                    if legs is None:
                        logger.info(
                            f"[{exchange}] spot history capture skipped: venue does not "
                            f"know order {order_id}"
                        )
                        return None
                    order_totals[order_id] = legs
                confirming = await client.read_account_history_tip(_SPOT_HISTORY_TIP_LIMIT)
                rows = await client.read_account_history_range(
                    tip_capture.anchor_item_id, tip_capture.tip_item_id
                )
        except Exception as exc:
            logger.info(f"[{exchange}] spot history range capture degraded: {exc}")
            return None
        if rows is None:
            logger.info(f"[{exchange}] spot history capture skipped: range read unfaithful")
            return None
        return SpotHistoryRangeCapture(
            evidence=HistoryRangeEvidence(
                tip_item_id=tip_capture.tip_item_id,
                confirming_tip_item_id=None if confirming is None else confirming.item_id,
                rows=rows,
            ),
            parsed_executions=tuple(parsed),
            order_totals=order_totals,
            venue_balances=venue_balances,
            anchor_watermark=anchor["source_watermark"],
        )

    async def _maybe_bootstrap_spot_anchor(
        self, work: _PortfolioReconciliationWork, evaluated_at: datetime
    ) -> None:
        """Attempt a spot-anchor bootstrap, degrading (log, no anchor) on any failure.

        Isolated from the reconciliation it follows: the whole attempt is bounded
        and every failure is caught here, so a bootstrap error can never fail the
        reconciliation or the observation.

        Args:
            work: The reconciliation work carrying the ``H0`` capture and boundary.
            evaluated_at: The reconciliation instant, reused as the anchor timestamp.
        """
        if work.cursor_capture is None or work.boundary is None:
            return
        try:
            async with asyncio.timeout(_PORTFOLIO_RECONCILIATION_TIMEOUT_S):
                await self._bootstrap_spot_anchor(work, evaluated_at)
        except Exception as exc:
            logger.warning(f"[{work.identity[1]}] spot anchor bootstrap degraded: {exc}")

    @staticmethod
    def _parse_spot_anchor_witness_rows(
        client: ExchangeClientBase,
        witness_rows: list[SpotExecutionWitnessRow],
        exchange: str,
    ) -> list[tuple[int, str, int, bool]] | None:
        """Decode the sealed execution prefix or log the first unusable row."""
        parsed: list[tuple[int, str, int, bool]] = []
        for row in witness_rows:
            row_exec_id = row["exec_id"]
            components = client.parse_execution_exec_id(row_exec_id) if row_exec_id else None
            if components is None:
                logger.info(
                    f"[{exchange}] spot anchor skipped: execution at scope_sequence "
                    f"{row['scope_sequence']} has no venue-scheme exec id "
                    f"({row_exec_id!r}) — the sealed prefix cannot be witnessed"
                )
                return None
            order_id, basis_units, is_terminal = components
            parsed.append((row["scope_sequence"], order_id, basis_units, is_terminal))
        return parsed

    @staticmethod
    def _spot_anchor_has_unattributed_market_fx(tip: VenueAccountHistoryTip) -> bool:
        """Return whether the captured page holds a MARKET_FX row without an order id.

        Attribution is the order id, never ``orderedBy``: a MARKET_FX row with
        no usable order id can be neither owned nor external, so the pure
        bootstrap refuses it as manual and unattributed.

        Args:
            tip: The captured ``H0`` history page.

        Returns:
            Whether any MARKET_FX row lacks a usable order id.
        """
        return any(
            item.operation_type == "MARKET_FX" and not is_venue_order_id(item.order_id)
            for item in tip.items
        )

    @classmethod
    def _spot_anchor_page_refuses_early(cls, tip: VenueAccountHistoryTip) -> bool:
        """Return whether the captured page holds a row the bootstrap must refuse.

        The cheap pre-read skip: a MARKET_FX or COMMISSION row without an order
        id, or any correcting entry, refuses whatever the owned order set is, so
        the cycle spends no further reads. The pure bootstrap refuses the same
        rows on its own.

        Args:
            tip: The captured ``H0`` history page.

        Returns:
            Whether the page dooms the bootstrap before any other read.
        """
        return cls._spot_anchor_has_unattributed_market_fx(tip) or any(
            item.correcting_entry
            or (item.operation_type == "COMMISSION" and not is_venue_order_id(item.order_id))
            for item in tip.items
        )

    @staticmethod
    def _spot_anchor_second_read(
        entries: list[NativeBalanceEntry],
    ) -> tuple[dict[str, Decimal], dict[str, Decimal] | None]:
        """Parse the reconciliation-time balance re-read into totals and reservations.

        Each amount prefers the venue's exact decimal and falls back to the float
        rendering; an entry reporting no reservation at all leaves the whole
        reservation map ``None``, because zero cannot be assumed.

        Args:
            entries: The re-read's native balance entries.

        Returns:
            The exact per-currency totals and reservations, or ``None`` for the
            reservations when any entry lacks one.
        """
        totals = {
            entry.currency: (
                Decimal(entry.total_decimal)
                if entry.total_decimal is not None
                else Decimal(str(entry.total))
            )
            for entry in entries
        }
        reserved: dict[str, Decimal] = {}
        for entry in entries:
            if entry.used_decimal is not None:
                reserved[entry.currency] = Decimal(entry.used_decimal)
            elif entry.used is not None:
                reserved[entry.currency] = Decimal(str(entry.used))
            else:
                return totals, None
        return totals, reserved

    async def _read_spot_anchor_balances(
        self,
        repository: SQLAlchemyRepository,
        client: ExchangeClientBase,
        state_id: int,
        exchange: str,
    ) -> _SpotAnchorBalanceReads | None:
        """Read both whole-balance reads, keeping each read's reserved funds.

        Args:
            repository: The durable repository holding the observer attempt.
            client: The account's exchange client for the re-read.
            state_id: The observed account-state version id.
            exchange: The account's exchange scope, for logging.

        Returns:
            Both reads, or ``None`` (logged) when the first read is unusable.
        """
        state_row = await repository.get_venue_account_state_version(state_id)
        if state_row is None or state_row["balances_json"] is None:
            logger.info(f"[{exchange}] spot anchor skipped: account state version unavailable")
            return None
        balances_1, reserved_1, venue_raw = parse_observed_balances(state_row["balances_json"])
        if not balances_1:
            logger.info(f"[{exchange}] spot anchor skipped: no exact venue-raw balances")
            return None
        second_request_started_at = datetime.now(UTC)
        balances_2, reserved_2 = self._spot_anchor_second_read(await client.read_native_balances())
        second_request_completed_at = datetime.now(UTC)
        return _SpotAnchorBalanceReads(
            state_row=state_row,
            balances_1=balances_1,
            reserved_1=reserved_1,
            venue_raw=venue_raw,
            balances_2=balances_2,
            reserved_2=reserved_2,
            second_request_started_at=second_request_started_at,
            second_request_completed_at=second_request_completed_at,
        )

    @staticmethod
    async def _read_spot_anchor_order_totals(
        client: ExchangeClientBase,
        order_ids: set[str],
        exchange: str,
    ) -> dict[str, VenueOrderFillLegs] | None:
        """Read lifetime fill totals or log the first venue-unknown order."""
        order_totals: dict[str, VenueOrderFillLegs] = {}
        for order_id in sorted(order_ids):
            legs = await client.read_order_fill_legs(order_id)
            if legs is None:
                logger.info(
                    f"[{exchange}] spot anchor skipped: venue does not know order {order_id}"
                )
                return None
            order_totals[order_id] = legs
        return order_totals

    async def _gather_spot_anchor_owned_witness(
        self,
        repository: SQLAlchemyRepository,
        client: ExchangeClientBase,
        identity: _PortfolioReconciliationKey,
        source_watermark: int,
        tip: VenueAccountHistoryTip,
    ) -> _SpotAnchorOwnedWitness | None:
        """Read the owned-order population and compose the owned witness map.

        The population is read after the history and watermark captures, so an
        own submit whose acceptance is not yet persisted leaves an unresolved
        Order or command, and an acceptance already persisted puts its order id
        into ``S``, where its fills need a witness inside the fixed watermark.
        Venue totals are read for every executed order and every owned order on
        the page. Witness refusals are logged and still handed to the pure
        bootstrap, which turns its ownership conjunctions into seal refusals.

        Args:
            repository: The durable repository.
            client: The account's exchange client.
            identity: The reconciliation work's account identity.
            source_watermark: The sealed-prefix watermark ``W``.
            tip: The captured ``H0`` history page.

        Returns:
            The population and witness outcome, or ``None`` (logged) when the
            prefix cannot be decoded or a venue order is unknown.
        """
        wallet, exchange, mode, _, _ = identity
        witness_rows = await repository.get_spot_execution_witness_rows(
            wallet, exchange, mode, source_watermark
        )
        population = await repository.get_spot_anchor_owned_order_population(wallet, exchange, mode)
        parsed = self._parse_spot_anchor_witness_rows(client, witness_rows, exchange)
        if parsed is None:
            return None
        owned_order_ids = population["owned_order_ids"]
        order_ids = {entry[1] for entry in parsed} | owned_page_order_ids(tip, owned_order_ids)
        order_totals = await self._read_spot_anchor_order_totals(client, order_ids, exchange)
        if order_totals is None:
            return None
        witnesses = build_owned_witnesses_from_reads(
            tip,
            parsed,
            order_totals,
            owned_order_ids,
            authoritative_execution_order_ids(witness_rows, population),
        )
        if witnesses.refusals:
            logger.info(f"[{exchange}] spot anchor witness unresolved: {list(witnesses.refusals)}")
        return _SpotAnchorOwnedWitness(population=population, witnesses=witnesses)

    @staticmethod
    def _spot_anchor_ownership_guarantee_version(exchange: str) -> str | None:
        """Return the recorded venue order-id guarantee's version for one exchange.

        Args:
            exchange: The account's exchange scope.

        Returns:
            The recorded Walutomat guarantee's version, or ``None`` for any
            other exchange or while the guarantee is unrecorded.
        """
        if exchange != ExchangeEnum.WALUTOMAT.value:
            return None
        return recorded_walutomat_order_ownership_guarantee_version()

    async def _gather_spot_anchor_observation(
        self, work: _PortfolioReconciliationWork, evaluated_at: datetime
    ) -> SpotAnchorObservation | None:
        """Gather the full anchor evidence without sealing or retaining it.

        Args:
            work: The reconciliation work carrying the ``H0`` capture and boundary.
            evaluated_at: The reconciliation instant for precision and margin checks.

        Returns:
            One complete observation, or None when a required read was unavailable.
        """
        repository = self._require_sqlalchemy_repository()
        client = self.exchange_client
        capture = work.cursor_capture
        boundary = work.boundary
        if client is None or capture is None or boundary is None:
            return None
        wallet, exchange, mode, session_id, sequence_id = work.identity
        if self._spot_anchor_page_refuses_early(capture.tip):
            logger.info(
                f"[{exchange}] spot anchor skipped: the history window holds a MARKET_FX or "
                f"COMMISSION row without an order id, or a correcting entry"
            )
            return None
        reads = await self._read_spot_anchor_balances(repository, client, work.state_id, exchange)
        if reads is None:
            return None
        tip_1 = await client.read_account_history_tip(_SPOT_ANCHOR_HISTORY_LIMIT)
        venue_cursor_confirmed_at = datetime.now(UTC)
        if tip_1 is None:
            logger.info(f"[{exchange}] spot anchor skipped: confirming history read unavailable")
            return None
        assets = sorted(reads.balances_1)
        evidence = await repository.get_spot_asset_precision_evidence(
            exchange, assets, evaluated_at
        )
        precision_certified = {
            asset: asset in evidence
            and is_spot_precision_plane_certified(
                exchange, asset, "balance", evidence[asset], evaluated_at
            )
            for asset in assets
        }
        margin_signal = await repository.has_spot_margin_reconciliation_signal(
            wallet, exchange, mode, evaluated_at
        )
        chain_tip = await repository.get_spot_execution_chain_tip(
            wallet,
            exchange,
            mode,
            0,
            execution_chain_genesis(wallet, exchange, mode),
            boundary.source_watermark,
        )
        owned = await self._gather_spot_anchor_owned_witness(
            repository, client, work.identity, boundary.source_watermark, capture.tip
        )
        if owned is None:
            return None
        state_row = reads.state_row
        anchor_timestamp = datetime.now(UTC)
        return SpotAnchorObservation(
            public_id=str(uuid7()),
            wallet_public_id=wallet,
            exchange=exchange,
            mode=mode,
            anchor_exists=False,
            balance_status=state_row["balance_status"],
            balances_are_venue_raw=reads.venue_raw,
            balance_read_bound_to_scope=(
                state_row["wallet_public_id"] == wallet
                and state_row["exchange"] == exchange
                and state_row["mode"] == mode
            ),
            venue_account_state_public_id=state_row["public_id"],
            balance_observation_id=(
                state_row["balance_payload_source_observation_id"]
                or state_row["current_attempt_observation_id"]
            ),
            session_id=session_id,
            sequence_id=sequence_id,
            balances_1=reads.balances_1,
            balances_2=reads.balances_2,
            balances_reserved=reads.reserved_1,
            source_watermark=boundary.source_watermark,
            watermark_unchanged=boundary.watermark_unchanged,
            source_chain_tip=chain_tip,
            tip_0=venue_history_tip_from_raw(capture.tip),
            tip_1_item_id=tip_1.item_id,
            history_window_reached_genesis=capture.tip.reached_genesis,
            precision_certified=precision_certified,
            margin_signal=margin_signal,
            execution_witnesses=owned.witnesses.witnesses,
            venue_cursor_requested_at=capture.requested_at,
            venue_cursor_observed_at=capture.observed_at,
            venue_cursor_confirmed_at=venue_cursor_confirmed_at,
            source_watermark_requested_at=boundary.as_of,
            source_watermark_captured_at=boundary.watermark_captured_at,
            first_request_started_at=boundary.request_started_at,
            first_request_completed_at=boundary.request_completed_at,
            second_request_started_at=reads.second_request_started_at,
            second_request_completed_at=reads.second_request_completed_at,
            timestamp=anchor_timestamp,
            balances_reserved_2=reads.reserved_2,
            ownership=owned.population,
            ownership_guarantee_version=self._spot_anchor_ownership_guarantee_version(exchange),
            external_only_operations_initiated=(
                client.initiates_external_only_history_operations is not False
            ),
            witness_refusals=owned.witnesses.refusals,
        )

    async def _bootstrap_spot_anchor(
        self, work: _PortfolioReconciliationWork, evaluated_at: datetime
    ) -> None:
        """Only seal a fully proven observation gathered in this cycle."""
        observation = await self._gather_spot_anchor_observation(work, evaluated_at)
        if observation is None:
            return
        exchange = observation.exchange
        try:
            anchor_row = build_spot_anchor(observation)
        except SpotAnchorNotCertifiableError as exc:
            logger.info(f"[{exchange}] spot anchor not certifiable: {list(exc.refusals)}")
            return
        await self._require_sqlalchemy_repository().record_spot_reconciliation_anchor(anchor_row)
        logger.info(
            f"[{exchange}] spot reconciliation anchor sealed at watermark "
            f"{observation.source_watermark}"
        )

    def _margin_cash_watch(self, client: ExchangeClientBase, mode: str) -> MarginCashWatch | None:
        """Watch for any order or client replacement before the first account read."""
        if (
            mode != "live"
            or not self._portfolio_reconciliation_dispatch_open
            or not isinstance(client, KrakenExchangeClient)
            or self._get_exchange_name() != ExchangeEnum.KRAKEN
        ):
            return None
        credential = self.loaded_credential_revision()
        wallet = self.wallet_public_id

        def watch() -> Callable[[], bool]:
            """Start an independent order watch without accepting a different key."""
            interrupted = self._margin_order_guard()

            def changed() -> bool:
                """Veto an interrupted generation or a different executor scope."""
                return (
                    interrupted()
                    or not self._portfolio_reconciliation_dispatch_open
                    or self.exchange_client is not client
                    or self.wallet_public_id != wallet
                    or self.loaded_credential_revision() != credential
                )

            return changed

        def next_evaluation() -> tuple[str, int]:
            """Allocate the actual settlement event separately from the account attempt."""
            return self._tracker.session_id, self._tracker.next_sequence(f"account.kraken.{wallet}")

        return MarginCashWatch(client, credential, watch(), watch, next_evaluation)

    def _arm_spot_account_reread(
        self, repository: SQLAlchemyRepository, watch: MarginCashWatch, blockers: frozenset[str]
    ) -> None:
        """Tie the next account read to committed facts for the original credential."""
        wallet = self.wallet_public_id

        def scope_current() -> bool:
            """Exclude an executor that has been stopped or has switched account scope."""
            return (
                self._portfolio_reconciliation_dispatch_open
                and self.wallet_public_id == wallet
                and self.exchange_client is watch.client
                and self.loaded_credential_revision() == watch.credential
                and self.repository is repository
            )

        async def reservation_proof() -> bool | None:
            """Read only committed reservation facts outside the wallet writer."""
            key = watch.credential
            interrupted = self._margin_order_guard()
            if key is None or not scope_current():
                return None
            if interrupted():
                return False
            try:
                async with repository.session() as session:
                    clear = await spot_reservation_clear_after_fill(session, wallet, blockers)
                if clear and not await margin_cash_key_current(repository, key):
                    return None
            except Exception as exc:
                logger.warning("Kraken Spot reservation reread deferred ({})", type(exc).__name__)
                return None
            if not scope_current():
                return None
            return clear and not interrupted()

        self._spot_account_reread.blocked_on_reservation(reservation_proof)

    async def _reconcile_margin_cash(
        self,
        repository: SQLAlchemyRepository,
        watch: MarginCashWatch | None,
        attempt: VenueAccountAttemptRow,
        state_id: int,
        boundary: SpotReplayBoundaryCapture | None,
    ) -> MarginCashPublication | None:
        """Avoid competing for the same evaluation identity after a cash decision."""
        if watch is None:
            return None
        scoped_watch = replace(
            watch, on_reservation_blocked=partial(self._arm_spot_account_reread, repository, watch)
        )
        try:
            async with asyncio.timeout(180):
                publication = await run_margin_cash_poll(
                    repository, scoped_watch, attempt, state_id, boundary
                )
            if publication is None:
                return None
            if publication.evaluation is not None:
                self._schedule_portfolio_drift_notification(publication.evaluation)
            if publication.changed:
                self._schedule_account_state_changed(
                    wallet_public_id=attempt["wallet_public_id"],
                    exchange=ExchangeEnum.KRAKEN,
                    mode=ExecutionModeEnum.LIVE,
                    kind="reconciliation",
                )
            return publication
        except Exception as exc:
            self._record_portfolio_reconciliation_failure(RuntimeError(type(exc).__name__))
            logger.warning("Kraken cash reconciliation failed ({})", type(exc).__name__)
            return MarginCashPublication(False)

    async def _wait_for_margin_cash(
        self, publication: MarginCashPublication, started: float, refreshed: bool
    ) -> bool:
        """Allow one early observation per run of transient failures on this executor."""
        due = started + _MARGIN_CASH_INTERVAL_S
        delay = max(5.0, due - self._task_last_pass["account_observer"])
        refresh = publication.refresh
        if refresh is None or refreshed or delay <= _MARGIN_CASH_REFRESH_DELAY_S:
            await self._spot_account_reread.wait(delay)
            return refreshed and refresh is not None
        await asyncio.sleep(_MARGIN_CASH_REFRESH_DELAY_S)
        try:
            if refresh.repository is self.repository and await refresh.allowed():
                return True
        except Exception as exc:
            logger.warning("Kraken cash refresh check failed ({})", type(exc).__name__)
        await asyncio.sleep(max(0.0, due - time.monotonic()))
        return False

    async def _account_observer_handler(self) -> None:
        """Supervised loop that observes and persists venue account truth (Phase 3).

        Fully INDEPENDENT of order reconciliation: it runs on its own cadence,
        its per-call fetches are separately bounded, and its failures increment
        only ``_account_observer_failure_count`` — never the order-recon
        counter and never the order-healing path. Observes once immediately on
        start. A Kraken cash poll includes its settlement delay in the interval.
        Other methods sleep ``_ACCOUNT_OBSERVE_INTERVAL_S`` after polling. Each cycle records a
        snapshot regardless of outcome (a failed read is persisted as an
        ``error`` observation so the last-good state stays visibly stale rather
        than vanishing).
        """
        exchange_name = self._get_exchange_name()
        refreshed = False
        while self.running:
            self._spot_account_reread.begin_poll()
            started = time.monotonic()
            try:
                cash = await self._observe_account_once()
                self._task_last_pass["account_observer"] = time.monotonic()
                if cash is not None:
                    refreshed = await self._wait_for_margin_cash(cash, started, refreshed)
                    continue
            except Exception as exc:
                self._account_observer_failure_count += 1
                logger.exception(f"[{exchange_name}] account observation cycle failed: {exc}")
            refreshed = False
            await self._spot_account_reread.wait(_ACCOUNT_OBSERVE_INTERVAL_S)

    async def _observe_account_once(self) -> MarginCashPublication | None:
        """Observe balances + positions once and persist the account snapshot.

        Balance and positions are SEPARATE venue reads with independent
        statuses and timestamps (not an atomic snapshot). The stored roll-up,
        retention, and provenance are all owned by the repository; this method
        only supplies the raw attempt. Persists nothing when no durable
        repository is attached.

        For live accounts the cycle also captures the scoped execution
        watermark (the unlocked committed ``max(scope_sequence)`` read)
        BEFORE the balance request starts and again after the balance and
        position reads complete — the only ordering under which the
        boundary's pre-balance certification is genuine. The boundary is
        assembled through the validating ``SpotReplayBoundaryCapture``
        constructor, bound to this cycle's exact account-state identity.
        Either capture failing — or the assembled fields failing validation —
        degrades only the boundary (absent before-read means no boundary at
        all; a failed after-read leaves the quiescence flag honestly False)
        — observation itself proceeds unaffected.

        Anchored live accounts additionally capture the venue history-range
        certificate evidence: the ``H_E`` tip pre-watermark (in the position
        the unanchored bootstrap's ``H0`` read occupies), then — after the
        snapshot commits — the witness rows, fill legs, confirming tip, and
        range pages. All evidence is complete BEFORE the reconciliation work
        is scheduled so dispatch stays pure and DB-only; every capture
        failure degrades to absent evidence, never a failed observation.

        Returns:
            The Kraken cash publication and any refresh request, or None for ordinary polling.
        """
        client = self.exchange_client
        repository = self.repository
        if client is None or not isinstance(repository, SQLAlchemyRepository):
            return None
        now = datetime.now(UTC)
        exchange_name = self._get_exchange_name()
        mode = self._account_mode()
        watch = self._margin_cash_watch(client, mode)
        capture_before: tuple[int, datetime, datetime] | None = None
        cursor_capture: _SpotAnchorCursorCapture | None = None
        history_tip: _SpotHistoryTipCapture | None = None
        if mode == "live":
            history_tip = await self._capture_spot_history_tip(
                repository, client, exchange_name, mode
            )
            if history_tip is None:
                cursor_capture = await self._capture_spot_anchor_cursor(
                    repository, client, exchange_name, mode
                )
            capture_before = await self._capture_spot_execution_watermark(
                repository, exchange_name, mode
            )
        self._execution_route = None
        request_started_at = datetime.now(UTC)
        (
            balance_status,
            balances_json,
            balance_observed_at,
            balance_error,
            balance_route,
        ) = await self._read_account_balances(client, now)
        request_completed_at = datetime.now(UTC)
        (
            position_status,
            open_positions_json,
            position_observed_at,
            position_error,
        ) = await self._read_account_positions(client, now)
        session_id = self._tracker.session_id
        sequence_id = self._tracker.next_sequence(
            f"account.{exchange_name}.{self.wallet_public_id}"
        )
        boundary: SpotReplayBoundaryCapture | None = None
        if capture_before is not None:
            capture_after = await self._capture_spot_execution_watermark(
                repository, exchange_name, mode
            )
            boundary = self._assemble_spot_replay_boundary(
                exchange=exchange_name,
                mode=mode,
                session_id=session_id,
                sequence_id=sequence_id,
                capture_before=capture_before,
                capture_after=capture_after,
                request_started_at=request_started_at,
                request_completed_at=request_completed_at,
            )
        authoritative_until: datetime | None = None
        if balance_status in ("observed", "simulated") and balance_observed_at is not None:
            authoritative_until = balance_observed_at + timedelta(
                seconds=_ACCOUNT_FRESHNESS_CEILING_S
            )
        attempt: VenueAccountAttemptRow = {
            "wallet_public_id": self.wallet_public_id,
            "exchange": exchange_name,
            "mode": mode,
            "balance_status": balance_status,
            "position_status": position_status,
            "valuation_status": "native_only",
            "balances_json": balances_json,
            "open_positions_json": open_positions_json,
            "balance_observed_at": balance_observed_at,
            "position_observed_at": position_observed_at,
            "authoritative_until": authoritative_until,
            "error": balance_error or position_error,
            "session_id": session_id,
            "sequence_id": sequence_id,
            "bus_time": now,
        }
        state_id = await repository.record_venue_account_snapshot(attempt)
        await self._capture_actual_balance_route(repository, state_id, balance_route)
        self._schedule_walutomat_balance_precision(repository, attempt)
        self._schedule_account_state_changed(
            wallet_public_id=attempt["wallet_public_id"],
            exchange=cast(OrderExchange, attempt["exchange"]),
            mode=cast(ExecutionMode, attempt["mode"]),
            kind="snapshot",
        )
        cash = await self._reconcile_margin_cash(repository, watch, attempt, state_id, boundary)
        if cash is not None:
            return cash
        history_capture: SpotHistoryRangeCapture | None = None
        if history_tip is not None and boundary is not None:
            history_capture = await self._capture_spot_history_range(
                repository,
                client,
                exchange_name,
                mode,
                history_tip,
                boundary,
                balances_json,
            )
        self._schedule_portfolio_reconciliation(
            state_id=state_id,
            attempt=attempt,
            position_capability=client.position_capability,
            boundary=boundary,
            cursor_capture=cursor_capture,
            history_capture=history_capture,
        )
        await self._observe_kraken_margin_ledger(repository, client, boundary, now)
        return None

    async def _observe_kraken_margin_ledger(
        self,
        repository: SQLAlchemyRepository,
        client: ExchangeClientBase,
        boundary: SpotReplayBoundaryCapture | None,
        pass_started_at: datetime,
    ) -> None:
        """Ingest Kraken ledger evidence without changing the account snapshot.

        Args:
            repository: Durable repository that already stored this cycle's snapshot.
            client: The executor's exchange client.
            boundary: This cycle's reconciliation boundary, when the capture succeeded.
            pass_started_at: Fixed end for a new window; resumed windows keep theirs.
        """
        mode = self._account_mode()
        if mode != "live" or not isinstance(client, KrakenExchangeClient):
            return
        exchange = self._get_exchange_name()
        order_changed = self._margin_order_guard()
        try:
            request = MarginLedgerObservationRequest(
                repository=repository,
                client=client,
                wallet_public_id=self.wallet_public_id,
                exchange=exchange,
                mode=mode,
                boundary=_ledger_boundary_mark(boundary),
                pass_started_at=pass_started_at,
                paused=order_changed(),
                pause_check=order_changed,
                credential_revision=self.loaded_credential_revision(),
            )
            async with asyncio.timeout(_MARGIN_LEDGER_OBSERVE_TIMEOUT_S):
                with background_ledger_reads(order_changed):
                    receipt = await run_kraken_margin_ledger_observation(request)
            if order_changed():
                logger.info("[{}] kraken margin ledger interrupted by order or shutdown", exchange)
            elif receipt is None:
                logger.info(
                    "[{}] kraken margin ledger skipped: no eligible window or data", exchange
                )
        except TimeoutError:
            logger.warning("[{}] kraken margin ledger observation timed out", exchange)
        except Exception as exc:
            logger.warning(
                "[{}] kraken margin ledger observation failed: {}", exchange, type(exc).__name__
            )

    def _margin_order_guard(self) -> Callable[[], bool]:
        """Remember any order overlapping this pass, even between private reads.

        Returns:
            A stop signal for shutdown, an in-flight command or a later command.
            Transient private REST contention is handled by the shared client.
        """
        generation = self._order_generation
        already_busy = self._order_inflight_started is not None

        def order_changed() -> bool:
            """Keep the original pass interrupted after an order finishes."""
            return (
                not self.running
                or already_busy
                or self._order_inflight_started is not None
                or generation != self._order_generation
            )

        return order_changed

    async def _capture_actual_balance_route(
        self,
        repository: SQLAlchemyRepository,
        state_id: int,
        selection: ExecutionRouteSelection | None,
    ) -> None:
        """Capture authority only for this successful response and selected client.

        Args:
            repository: Actual observer persistence and wallet fence provider.
            state_id: State identity returned by the same observer cycle.
            selection: Public route returned with that exact native balance read.
        """
        self._execution_route = None
        if selection is None:
            return
        try:
            self._require_selected_balance_route(selection)
            topic = f"execution-route.{self._get_exchange_name()}.{self.wallet_public_id}"
            identity = ExecutionEvidenceIdentity(
                public_id=str(uuid7()),
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(topic),
            )
            self._execution_route = await capture_observed_execution_route(
                repository, selection, state_id, identity
            )
        except Exception as error:
            logger.warning(
                "Actual balance route unavailable; execution admission held ({})",
                type(error).__name__,
            )

    def _require_selected_balance_route(self, selection: ExecutionRouteSelection) -> None:
        """Match actual response scope with the exact credential selected at startup.

        Args:
            selection: Validated public proof returned by the actual client read.

        Raises:
            ValueError: If response scope or selected credential identity differs.
        """
        scope = selection.scope
        if (scope.wallet_public_id, scope.exchange, scope.mode) != (
            self.wallet_public_id,
            self._get_exchange_name(),
            self._account_mode(),
        ):
            raise ValueError("actual_balance_route_executor_mismatch")
        actual = self._require_exchange_client().execution_client_selection()
        if actual is None or actual != client_selection_from_authority(selection):
            raise ValueError("actual_balance_route_client_mismatch")
        if scope.environment == "paper":
            return
        selected = self._credential_version
        if selected is None or (
            selected.public_id,
            selected.timestamp,
            selected.wallet_public_id,
            selected.exchange,
        ) != (
            selection.credential_public_id,
            selection.credential_timestamp,
            scope.wallet_public_id,
            scope.exchange,
        ):
            raise ValueError("actual_balance_route_selected_credential_mismatch")

    def _account_mode(self) -> str:
        """Return the account-truth mode for this executor (paper venue → paper)."""
        if self._get_exchange_name() == ExchangeEnum.PAPER:
            return "paper"
        return "live"

    async def _capture_spot_execution_watermark(
        self,
        repository: SQLAlchemyRepository,
        exchange: str,
        mode: str,
    ) -> tuple[int, datetime, datetime] | None:
        """Read the scoped execution watermark, degrading to absence.

        Returns ``(watermark, as_of, captured_at)`` where ``as_of`` is the
        instant the S4c-4 bundle must pin its temporal reads to (it no
        longer defines scope membership — the stored scope columns do) and
        ``captured_at`` is taken AFTER the durable read returns, so the
        watermark provably reflects history no newer than that instant.
        The repository capture is an unlocked, index-only committed
        ``max(scope_sequence)`` read — never a serialization point, so it
        cannot stall behind fill ingest. Remaining failure modes are a
        malformed wallet identity, a database error, or the shared
        per-fetch timeout here; any failure returns ``None`` so the cycle
        carries an explicitly ABSENT boundary instead of a fabricated one,
        and the venue observation itself is never broken or delayed beyond
        the same per-fetch bound the balance and position reads already
        honor.
        """
        try:
            async with asyncio.timeout(_ACCOUNT_FETCH_TIMEOUT_S):
                watermark, as_of = await repository.get_spot_execution_watermark(
                    self.wallet_public_id,
                    exchange,
                    mode,
                    datetime.now(UTC),
                )
        except Exception as exc:
            logger.warning(f"[{exchange}] spot execution watermark capture failed: {exc}")
            return None
        return watermark, as_of, datetime.now(UTC)

    def _assemble_spot_replay_boundary(
        self,
        *,
        exchange: str,
        mode: str,
        session_id: str,
        sequence_id: int,
        capture_before: tuple[int, datetime, datetime],
        capture_after: tuple[int, datetime, datetime] | None,
        request_started_at: datetime,
        request_completed_at: datetime,
    ) -> SpotReplayBoundaryCapture | None:
        """Build one validated, identity-bound boundary or honestly none.

        Construction runs the ``SpotReplayBoundaryCapture`` validation —
        watermark sign, timestamp awareness and ordering, after-read
        coherence, quiescence-flag consistency — and binds the capture to
        this exact cycle's ``(wallet, exchange, mode, session, sequence)``
        identity so dispatch can refuse foreign or stale-cycle captures. A
        validation failure (for example a wall-clock step inverting the
        capture ordering, or a scope change regressing the after-read)
        degrades to an ABSENT boundary rather than failing the observation
        cycle: every failure mode here may cost the certificate, never the
        snapshot.
        """
        watermark_before, as_of, watermark_captured_at = capture_before
        try:
            return SpotReplayBoundaryCapture(
                wallet_public_id=self.wallet_public_id,
                exchange=exchange,
                mode=mode,
                session_id=session_id,
                sequence_id=sequence_id,
                source_watermark=watermark_before,
                as_of=as_of,
                watermark_captured_at=watermark_captured_at,
                request_started_at=request_started_at,
                request_completed_at=request_completed_at,
                watermark_after=None if capture_after is None else capture_after[0],
                watermark_after_captured_at=None if capture_after is None else capture_after[2],
                watermark_unchanged=capture_after is not None
                and capture_after[0] == watermark_before,
            )
        except ValueError as exc:
            logger.warning(f"[{exchange}] spot replay boundary capture rejected: {exc}")
            return None

    async def _read_account_balances(
        self, client: ExchangeClientBase, now: datetime
    ) -> tuple[str, str | None, datetime | None, str | None, ExecutionRouteSelection | None]:
        """Read native balances, mapping capability/outcome to a fail-closed status.

        Returns status, material, observed clock, error and optional same-read route.
        An ``unsupported`` venue never calls the reader; a structural
        ``NotImplementedError`` is ``unsupported``; any other failure (incl.
        timeout) is ``error`` with the payload/timestamp left NULL so the
        repository retains the last-good balance stale-visible. A successful
        read is ``observed`` (or ``simulated`` for paper) with the serialized
        native balances (an empty account serializes to ``[]``, never NULL).

        Args:
            client: The executor's authenticated venue client.
            now: The observation instant.

        Returns:
            The balance status tuple.
        """
        capability = client.balance_capability
        if capability is CapabilityStatus.UNSUPPORTED:
            return "unsupported", None, None, None, None
        try:
            async with asyncio.timeout(_ACCOUNT_FETCH_TIMEOUT_S):
                observation = await client.read_native_balance_observation()
        except NotImplementedError:
            return "unsupported", None, None, None, None
        except Exception as exc:
            logger.warning(f"[{self._get_exchange_name()}] native balance read failed: {exc}")
            error = str(exc) or exc.__class__.__name__
            return "error", None, None, error[:512], None
        if capability is CapabilityStatus.SUPPORTED:
            return (
                "observed",
                self._serialize_native_balances(observation.entries),
                now,
                None,
                observation.route,
            )
        if capability is CapabilityStatus.SIMULATED:
            return (
                "simulated",
                self._serialize_native_balances(observation.entries),
                now,
                None,
                observation.route,
            )
        return "error", None, None, _ACCOUNT_UNEXPECTED_BALANCE_CAPABILITY_MSG, None

    async def _read_account_positions(
        self, client: ExchangeClientBase, now: datetime
    ) -> tuple[str, str | None, datetime | None, str | None]:
        """Read positions under the observer-only capability declaration.

        Returns ``(position_status, open_positions_json, position_observed_at,
        error)``. ``not_applicable`` (venue has no positions) and
        ``unsupported`` never call the reader and clear the component; a
        structural ``NotImplementedError`` is ``unsupported``; any other
        failure is ``error``. A successful read is ``observed`` with the
        serialized positions (empty book → ``[]``, never NULL).

        ``position_observation_capability`` answers only whether this client can
        see a faithful book. Reconciliation independently consumes only
        ``position_capability`` and may deliberately disagree. Position failure
        text is persisted in the account row's shared ``error`` column, so a
        future consumer must inspect the component statuses rather than infer a
        balance failure from ``error IS NOT NULL``.

        Args:
            client: The executor's authenticated venue client.
            now: The observation instant.

        Returns:
            The position status tuple.
        """
        capability = client.position_observation_capability
        if capability is CapabilityStatus.NOT_APPLICABLE:
            return "not_applicable", None, None, None
        if capability is CapabilityStatus.UNSUPPORTED:
            return "unsupported", None, None, None
        if isinstance(client, KrakenFuturesExchangeClient):
            if capability is not CapabilityStatus.SUPPORTED:
                return "error", None, None, _ACCOUNT_UNEXPECTED_POSITION_CAPABILITY_MSG
            return await self._read_native_inventory_positions(client)
        try:
            async with asyncio.timeout(_ACCOUNT_FETCH_TIMEOUT_S):
                positions = await client.read_native_positions()
        except NotImplementedError:
            return "unsupported", None, None, None
        except Exception as exc:
            logger.warning(f"[{self._get_exchange_name()}] native position read failed: {exc}")
            error = str(exc) or exc.__class__.__name__
            return "error", None, None, error[:512]
        if capability is CapabilityStatus.SUPPORTED:
            return "observed", self._serialize_open_positions(positions), now, None
        return "error", None, None, _ACCOUNT_UNEXPECTED_POSITION_CAPABILITY_MSG

    @staticmethod
    def _parse_ticker_mark_mapping(
        raw_marks: object, observed_at: datetime, max_age: timedelta
    ) -> dict[str, tuple[float, datetime]]:
        """Only accept valid marks within the inventory observation's freshness window."""
        if not isinstance(raw_marks, Mapping):
            return {}
        marks: dict[str, tuple[float, datetime]] = {}
        for symbol, entry in raw_marks.items():
            if not isinstance(symbol, str) or not isinstance(entry, tuple) or len(entry) != 2:
                continue
            raw_price, raw_ts = entry
            if (
                isinstance(raw_price, int | float)
                and not isinstance(raw_price, bool)
                and is_positive_finite(raw_price)
                and isinstance(raw_ts, datetime)
                and raw_ts.tzinfo is not None
                and observed_at - max_age <= raw_ts <= observed_at
            ):
                marks[symbol] = (float(raw_price), raw_ts)
        return marks

    async def _resolve_native_inventory_ticker_marks(
        self,
        snapshot: FuturesOpenPositionsSnapshot,
        original_entity: bytes,
        observed_at: datetime,
    ) -> dict[str, tuple[float, datetime]]:
        """Look up fresh local futures ticker marks once with a single cycle timeout."""
        repository = self.repository
        if repository is None or not snapshot.positions:
            return {}
        originals = cast(
            list[dict[str, object]],
            decode_private_execution_receipt(original_entity)["openPositions"],
        )
        needed_symbols: set[str] = set()
        for position, original in zip(snapshot.positions, originals, strict=True):
            if original.get("markPrice") is None:
                try:
                    needed_symbols.add(kraken_futures_ws_to_native(position.wire_symbol.upper()))
                except ValueError as exc:
                    raise FuturesInventoryPresentationError("symbol_alias", str(exc)) from exc
        if not needed_symbols:
            return {}
        max_age = timedelta(seconds=STALENESS_THRESHOLD_SECONDS)
        exchange = self._get_exchange_name()
        try:
            async with asyncio.timeout(_NATIVE_INVENTORY_TICKER_TIMEOUT_S):
                raw_marks: object = await repository.get_latest_fresh_tick_marks(
                    sorted(needed_symbols), exchange, observed_at, max_age
                )
        except Exception as exc:
            logger.warning(
                f"[{exchange}] Futures inventory ticker mark lookup failed: "
                f"{exc.__class__.__name__}"
            )
            return {}
        return self._parse_ticker_mark_mapping(raw_marks, observed_at, max_age)

    async def _read_native_inventory_positions(
        self, client: KrakenFuturesExchangeClient
    ) -> tuple[str, str | None, datetime | None, str | None]:
        """Project only qualified original positions, preserving unavailable and original source age."""
        stage = "inventory_lookup"
        try:
            async with asyncio.timeout(_ACCOUNT_FETCH_TIMEOUT_S):
                current = await self._current_native_inventory(
                    client, "kraken_futures.open_positions"
                )
            if not current.available:
                return "error", None, None, current.reason
            stage = "snapshot_validation"
            if not isinstance(current.snapshot, FuturesOpenPositionsSnapshot):
                raise ValueError("inventory_positions_snapshot_required")
            outcome = current.outcome
            if outcome is None or not isinstance(outcome.result, FuturesInventoryReadSource):
                raise ValueError("inventory_positions_original_source_required")
            source = outcome.result
            stage = "payload_decode"
            raw_entity = base64.b64decode(source.body, validate=True)
            stage = "ticker_mark_lookup"
            fallback_marks = await self._resolve_native_inventory_ticker_marks(
                current.snapshot, raw_entity, source.observed_at
            )
            stage = "presentation"
            payload = serialize_futures_inventory_positions(
                current.snapshot,
                raw_entity,
                source.observed_at,
                fallback_marks=fallback_marks,
            )
        except Exception as exc:
            error_stage = exc.stage if isinstance(exc, FuturesInventoryPresentationError) else stage
            logger.warning(
                f"[{self._get_exchange_name()}] Native inventory position presentation "
                f"failed at stage={error_stage}: {exc.__class__.__name__}"
            )
            return "error", None, None, "inventory_positions_presentation_unavailable"
        return "observed", payload, source.observed_at, None

    @staticmethod
    def _serialize_native_balances(entries: list[NativeBalanceEntry]) -> str:
        """Serialize native balance entries to a stable JSON array (Phase 3)."""
        payload: list[dict[str, str | float | None]] = []
        for entry in entries:
            item: dict[str, str | float | None] = {
                "currency": entry.currency,
                "total": entry.total,
                "free": entry.free,
                "used": entry.used,
            }
            if (
                entry.total_decimal is not None
                or entry.free_decimal is not None
                or entry.used_decimal is not None
            ):
                item["total_decimal"] = entry.total_decimal
                item["free_decimal"] = entry.free_decimal
                item["used_decimal"] = entry.used_decimal
                item["numeric_provenance"] = entry.numeric_provenance
            payload.append(item)
        return json.dumps(payload)

    @staticmethod
    def _serialize_open_positions(positions: list[OpenPositionSnapshot]) -> str:
        """Serialize open positions to a stable JSON array (Phase 3)."""
        return json.dumps(
            [
                {
                    "symbol": p.symbol,
                    "side": p.side.value,
                    "size": p.size,
                    "entry_price": p.entry_price,
                    "mark_price": p.mark_price,
                    "unrealized_pnl": p.unrealized_pnl,
                    "unrealized_funding": p.unrealized_funding,
                    "timestamp": p.timestamp.isoformat(),
                    **_position_evidence_fields(p),
                }
                for p in positions
            ]
        )

    async def _reconcile_with_exchange(self) -> bool:
        """Run one reconciliation cycle, serialized on ``_recon_lock``.

        Two callers exist: the periodic 60s handler and the stream
        supervisor's post-reconnect heal. Unserialized, two concurrent
        cycles could both observe the same fill gap and double-emit the
        corrective execution — the lock became necessary exactly when the
        second caller appeared.

        The whole cycle INCLUDING lock acquisition is bounded by
        ``_RECON_CYCLE_TIMEOUT_S``: a hung venue call used to hold the
        lock forever, wedging both callers permanently. Cancellation via
        the timeout releases the lock (async-with), and the next periodic
        cycle recomputes any cancelled corrective idempotently (stable
        synthetic exec ids).

        Returns:
            Whether the venue answered; see
            :meth:`_reconcile_with_exchange_unlocked`.

        Raises:
            TimeoutError: When the cycle exceeded the bound; callers log
                and retry on their own schedule.
        """
        async with asyncio.timeout(_RECON_CYCLE_TIMEOUT_S), self._recon_lock:
            return await self._reconcile_with_exchange_unlocked()

    async def _post_reconnect_reconcile(self) -> None:
        """Best-effort recon pass before re-entering a respawned stream.

        Heals the dark-window fill/terminal gap promptly (instead of
        waiting up to a full periodic cycle) and orders "recon heals
        first, then resubscribe with no snapshot" — closing the window
        where a corrective fill and a venue replay could interleave.
        Failures are logged and never block the resubscribe: the periodic
        cycle remains the steady-state backstop. A pass the venue did not
        answer restarts the recovery streak; an answered one does not extend
        it, because the streak relies on the periodic spacing.
        """
        try:
            if not await self._reconcile_with_exchange():
                self._venue_recon_success_streak = 0
        except Exception:
            self._venue_recon_success_streak = 0
            logger.exception(
                f"[{self._get_exchange_name()}] Post-reconnect reconciliation "
                f"failed - resubscribing anyway"
            )

    async def _reconcile_with_exchange_unlocked(self) -> bool:
        """Run one reconciliation cycle against the exchange API.

        Queries exchange for current order state and balances,
        compares with local pending orders, and processes corrective
        fills for detected gaps. Uses get_order() to verify the actual
        terminal status of disappeared orders (not just absent from
        open set). Parked ambiguous-submit entries (no exchange id yet,
        ``submit_ambiguous`` set) get a fresh venue-verification round
        each cycle, and entries whose durable ``order_accepted`` write
        failed (``accept_event_pending``) get the write retried until
        it sticks — the 60s loop is the steady-state resolver for
        everything the inline paths could not settle. Confirmed cancel
        terminals that could not be recorded inline are retried first, so
        the Kraken Futures early return cannot skip them.

        Returns:
            True when the venue answered. False without a client, or when the
            native Futures inventory was unavailable, which that reader
            reports without raising.
        """
        await self._retry_unrecorded_order_terminals()
        if self.exchange_client is None:
            return False
        exchange_name = self._get_exchange_name()
        await self._enforce_live_halt_at_venue(self.exchange_client)

        if isinstance(self.exchange_client, KrakenFuturesExchangeClient):
            await self._retry_native_confirmed_terminals(exchange_name)
            return await self._recover_native_inventory_orders(self.exchange_client, exchange_name)

        try:
            await self._reconcile_order_reads(self.exchange_client, exchange_name)
        except Exception:
            await self._refresh_kraken_wallet_exposure()
            raise

        await self._refresh_kraken_wallet_exposure()
        await self._warn_on_balance_mismatches(exchange_name)
        return True

    async def _reconcile_order_reads(
        self, client: ExchangeClientBase, exchange_name: OrderExchange
    ) -> None:
        """Reconcile open and disappeared orders independently of wallet evidence."""
        await self._retry_failed_spot_recoveries(exchange_name)
        await self._retry_pending_reconciliation_work()

        pending_at_snapshot = set(self.pending_orders)
        with background_private_reads():
            exchange_orders = await client.get_orders(status=ExchangeOrderStatusEnum.OPEN)
        exchange_by_id = {o.id: o for o in exchange_orders}

        await self._resolve_ambiguous_reconciliation_batch(exchange_name)
        await self._reconcile_tracked_orders(exchange_name, exchange_by_id)

        adopted_this_cycle: set[str] = set()
        await self._adopt_ghost_orders(exchange_orders, adopted_this_cycle, pending_at_snapshot)
        await self._verify_unresolved_dispatched(adopted_this_cycle)
        await self._recover_orders_missing_db_row(exchange_name, adopted_this_cycle)

    async def _retry_native_confirmed_terminals(self, exchange_name: OrderExchange) -> None:
        """Retry confirmed terminals before observing native Futures inventory.

        The native inventory cannot infer terminal status from absence. A saved
        stream terminal or cancel confirmation authorizes the persistence retry.
        When a confirmed cancel is held for unbooked fills on a live
        :class:`KrakenFuturesExchangeClient`, native reconciliation refreshes
        unproven status (within the venue status window) and recovers missed
        WebSocket fills from the fills endpoint (which has no 5-second terminal
        window) before retrying finalization. A withheld ``CANCELLED`` publishes
        once the cancel finishes; any fill that still cannot be proven or booked
        stays held and escalates once. A failed read during a review is repeated
        until the fixed end of the review, so it cannot close an order too early.
        """
        for client_id in tuple(self.pending_orders):
            pending = self.pending_orders.get(client_id)
            if pending is None or pending.terminal_row_projection == "blocked":
                continue
            if pending.awaiting_terminal_review():
                continue
            if pending.terminal_review_at is not None or (
                (
                    pending.stream_terminal_pending is not None
                    or pending.confirmed_requested_cancel is not None
                )
                and not covers_fill_quantity(
                    pending.last_seen_cum_qty, pending.cancel_reported_filled
                )
            ):
                await self._recover_native_held_cancel_fills(pending, exchange_name)
            await self._finish_native_terminal(pending, exchange_name)
            await self._keep_open_reported_fill(pending, exchange_name)
            self._escalate_unbookable_cancel_fill(pending, exchange_name)

    async def _keep_open_reported_fill(
        self, pending: PendingOrderState, exchange_name: OrderExchange
    ) -> None:
        """Store the reported fill of an order that is still tracked after its last read."""
        exchange_oid = self._held_cancel_exchange_order_id(pending)
        async with pending.fill_lock:
            if exchange_oid and self.pending_orders.get(pending.request.client_order_id) is pending:
                await self._keep_reported_fill(pending, exchange_oid, exchange_name)

    async def _finish_native_terminal(
        self, pending: PendingOrderState, exchange_name: OrderExchange
    ) -> None:
        """Close a Futures order whose end is confirmed, unless its review goes on.

        Args:
            pending: Order with a saved stream terminal or a confirmed cancel.
            exchange_name: Executor exchange.
        """
        if pending.stream_terminal_pending is not None:
            tracked = self.pending_orders.get(pending.request.client_order_id) is pending
            if tracked and not pending.review_continues():
                await self._process_execution(pending.stream_terminal_pending)
        elif (cancel := pending.confirmed_requested_cancel) is not None:
            was_held = pending.cancel_event_held
            if await self._finalize_successful_cancel(cancel, exchange_name) and was_held:
                pub_qty = self._published_cancel_quantity(
                    exchange_name,
                    pending,
                    pending.cancel_proven_filled,
                    pending.cancel_reported_filled,
                )
                await self._publish_cancel_event(
                    cancel,
                    OrderEventEnum.CANCELLED,
                    cumulative_filled_quantity=pub_qty,
                    holder=pending,
                )

    @staticmethod
    def _held_cancel_exchange_order_id(pending: PendingOrderState) -> str | None:
        """Return the venue order id for a tracked order with a held confirmed cancel."""
        if pending.confirmed_requested_cancel is not None:
            return pending.confirmed_requested_cancel.exchange_order_id
        if pending.stream_terminal_pending is not None:
            return pending.stream_terminal_pending.order_id
        return pending.exchange_order_id

    async def _refresh_native_held_cancel_status(
        self,
        pending: PendingOrderState,
        exchange_oid: str,
        exchange_name: OrderExchange,
    ) -> None:
        """Attempt one corroborated status read-back when a held cancel lacks a proven fill.

        If the status can't be read or doesn't show the end, the list of fills
        alone still says what to book. A status without a proven fill counts as a
        venue read only together with a usable list of fills, so an outage of that
        list alone never closes the order.
        """
        try:
            snapshot = await self._get_order_for_expected_amount(
                exchange_oid,
                pending.request.instrument,
                float(pending.request.quantity),
            )
        except OrderNotFoundError:
            logger.info(
                f"[{exchange_name}] Native held-cancel read-back: {exchange_oid} is not listed "
                f"and its end is not visible yet"
            )
            fills = await self._note_listed_fills(pending, exchange_oid, exchange_name)
            pending.note_venue_read(answered=fills is not None)
            return
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Native held-cancel status read-back unavailable for "
                f"{exchange_oid}: {exc}"
            )
            fills = await self._note_listed_fills(pending, exchange_oid, exchange_name)
            pending.note_venue_read(answered=bool(fills))
            return
        if _is_inferred_end(snapshot):
            pending.note_venue_read()
            await self._note_inferred_end(pending, snapshot, exchange_name)
        elif snapshot.status in (
            ExchangeOrderStatusEnum.CLOSED,
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.EXPIRED,
        ):
            await self._hold_for_reported_fill(pending, snapshot)
            if _proven_cancelled_fill(snapshot) is None:
                fills = await self._note_listed_fills(pending, exchange_oid, exchange_name)
                pending.note_venue_read(answered=fills is not None)
            else:
                pending.review_unanswered = False
        else:
            await self._note_open_order(pending, snapshot)

    async def _note_open_order(
        self, pending: PendingOrderState, snapshot: ExchangeOrderSnapshot
    ) -> None:
        """Start the review over for an order that the venue shows as open again.

        What the venue says is filled can't shrink, so it counts as reported.
        It isn't final, because an open order can fill further. An order that
        was closed during the read is left alone, so that a later report can
        still reopen it.

        Args:
            pending: Tracked order whose ``fill_lock`` the caller doesn't hold.
            snapshot: Venue read that shows the order as open.
        """
        async with pending.fill_lock:
            if self.pending_orders.get(pending.request.client_order_id) is not pending:
                return
            pending.forget_inferred_fill()
            if pending.terminal_review_at is not None:
                pending.terminal_review_at = time.monotonic() + TERMINAL_REVIEW_SECONDS
            if getattr(snapshot, "filled_reported", True) and is_positive_finite(snapshot.filled):
                self._update_cancel_fill_floor(
                    pending, reported_filled=snapshot.filled, proven_filled=None
                )

    async def _note_listed_fills(
        self, pending: PendingOrderState, exchange_oid: str, exchange_name: OrderExchange
    ) -> list[KrakenFuturesOrderFill] | None:
        """Take the venue's list of fills as reported while the order's status says nothing.

        Args:
            pending: Tracked order whose ``fill_lock`` the caller doesn't hold.
            exchange_oid: Venue-assigned order id.
            exchange_name: Executor exchange.

        Returns:
            The listed fills of the order, or None if the list can't be read or used,
            or may lack a fill.
        """
        client = cast(KrakenFuturesExchangeClient, self.exchange_client)
        listed = await self._fetch_native_order_fills(client, exchange_oid, exchange_name)
        if listed is None:
            return None
        if listed.fills:
            async with pending.fill_lock:
                if self.pending_orders.get(pending.request.client_order_id) is pending:
                    self._update_cancel_fill_floor(
                        pending, reported_filled=total_fill_size(listed.fills), proven_filled=None
                    )
        return listed.fills if listed.complete else None

    @staticmethod
    def _build_native_recovered_fill_update(
        exchange_oid: str,
        pending: PendingOrderState,
        fill: KrakenFuturesOrderFill,
    ) -> ExecutionUpdate:
        """Build one per-fill ExecutionUpdate carrying the venue's own fill_id, price, and fee."""
        fee_usd: float | None = fill.fee_paid if fill.fee_currency == "USD" else None
        fees: list[ExecutionFeeBreakdown] | None = None
        if fill.fee_paid is not None and fill.fee_currency and fill.fee_currency != "USD":
            fees = [
                ExecutionFeeBreakdown(
                    asset=fill.fee_currency,
                    quantity=fill.fee_paid,
                    quantity_decimal=fill.fee_decimal,
                )
            ]
        return ExecutionUpdate(
            order_id=exchange_oid,
            exec_type="trade",
            symbol=pending.request.instrument,
            side=OrderSideEnum(pending.request.side),
            order_type=ExchangeOrderTypeEnum(pending.request.order_type),
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=fill.timestamp,
            last_qty=fill.size,
            last_price=fill.price,
            exec_id=fill.fill_id,
            cl_ord_id=pending.request.client_order_id,
            liquidity_ind=fill.liquidity_ind,
            fee_usd_equiv=fee_usd,
            last_qty_decimal=fill.size_decimal,
            last_price_decimal=fill.price_decimal,
            fee_usd_equiv_decimal=fill.fee_decimal if fill.fee_currency == "USD" else None,
            fees=fees,
        )

    async def _fetch_native_order_fills(
        self,
        client: KrakenFuturesExchangeClient,
        exchange_oid: str,
        exchange_name: OrderExchange,
    ) -> KrakenFuturesOrderFills | None:
        """Fetch per-fill venue records for a held Kraken Futures cancel, failing closed on error."""
        try:
            fills = await client.get_order_fills(exchange_oid)
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Native held-cancel fills lookup failed for "
                f"{exchange_oid}: {exc}"
            )
            return None
        if fills is None or not fills.complete:
            logger.warning(
                f"[{exchange_name}] Native held-cancel fills of {exchange_oid} are "
                f"{'unusable' if fills is None else 'incomplete'}"
            )
        return fills

    @staticmethod
    def _native_fills_match_total(
        fills: list[KrakenFuturesOrderFill],
        target_total: float,
        *,
        prior_booked: float = 0.0,
        page_fill_count: int | None = None,
    ) -> bool:
        """Return whether ``prior_booked + sum(fills)`` matches ``target_total``.

        When every fill supplies exact ``size_decimal`` evidence and
        ``prior_booked == 0.0``, require the exact ``Decimal`` sum to convert to
        ``target_total`` directly. Otherwise allow only IEEE-754 binary64
        summation error scaled by the verified page fill count
        (``max(16, 2 * fill_count) * sys.float_info.epsilon`` relative,
        ``1e-12`` absolute) so sequential binary64 accumulation drift cannot
        block a proven page while genuine shortfalls still fail closed.
        """
        exact_sizes = [fill.size_decimal for fill in fills if fill.size_decimal is not None]
        if not prior_booked and len(exact_sizes) == len(fills):
            exact_sum = sum((Decimal(size) for size in exact_sizes), Decimal(0))
            return float(exact_sum) == target_total
        actual = math.fsum((prior_booked, *(fill.size for fill in fills)))
        fill_count = len(fills) if page_fill_count is None else page_fill_count
        rel_tol = max(16, fill_count * 2) * sys.float_info.epsilon
        return math.isclose(
            actual,
            target_total,
            rel_tol=rel_tol,
            abs_tol=1e-12,
        )

    def _select_native_unmatched_fills(
        self,
        exchange_name: OrderExchange,
        exchange_oid: str,
        pending: PendingOrderState,
        venue_fills: list[KrakenFuturesOrderFill],
        target_filled: float,
    ) -> list[KrakenFuturesOrderFill] | None:
        """Return validated unmatched fills (possibly empty) when whole-order coverage is proven."""
        if not self._native_fills_match_total(venue_fills, target_filled):
            covered_qty = math.fsum(fill.size for fill in venue_fills)
            logger.warning(
                f"[{exchange_name}] Native held-cancel fills page for {exchange_oid} covers "
                f"{covered_qty} vs proven terminal total {target_filled}; keeping cancel held"
            )
            return None
        unmatched = [
            fill for fill in venue_fills if not self._has_published_exec_id(fill.fill_id, pending)
        ]
        if not self._native_fills_match_total(
            unmatched,
            target_filled,
            prior_booked=pending.last_seen_cum_qty,
            page_fill_count=len(venue_fills),
        ):
            needed_gap = target_filled - pending.last_seen_cum_qty
            unmatched_qty = math.fsum(fill.size for fill in unmatched)
            logger.warning(
                f"[{exchange_name}] Native held-cancel unmatched fills for {exchange_oid} sum to "
                f"{unmatched_qty} vs missing gap {needed_gap}; refusing ambiguous fill replay"
            )
            return None
        return unmatched

    async def _prepare_native_held_cancel_target(
        self,
        pending: PendingOrderState,
        exchange_oid: str,
        exchange_name: OrderExchange,
    ) -> float | None:
        """Refresh unproven cancel status, drain local queues, and return target filled qty.

        Without proof the highest report is the target. The replay checks the
        whole list of fills against it, and booking doesn't make it final.
        """
        if pending.cancel_proven_filled is None:
            await self._refresh_native_held_cancel_status(pending, exchange_oid, exchange_name)
        target_filled = pending.cancel_proven_filled
        if target_filled is None:
            target_filled = pending.cancel_unproven_filled
        if target_filled is None or target_filled <= pending.last_seen_cum_qty + 1e-12:
            return None
        if pending.recovery_blocked is not None:
            return None
        if (
            pending.unpublished_fills or self._has_unresolved_fill_frames(exchange_oid)
        ) and not await self._replay_before_correction(pending, exchange_oid):
            return None
        if target_filled <= pending.last_seen_cum_qty + 1e-12:
            return None
        return target_filled

    async def _replay_native_unmatched_fills(
        self,
        exchange_name: OrderExchange,
        exchange_oid: str,
        pending: PendingOrderState,
        unmatched: list[KrakenFuturesOrderFill],
    ) -> bool:
        """Replay unmatched native fills unless fee deferral postpones booking."""
        if not unmatched:
            return True
        missing_fee = any(fill.fee_paid is None or not fill.fee_currency for fill in unmatched)
        if (
            missing_fee
            and self._maybe_defer_fee_source(
                exchange_name, exchange_oid, snapshot_has_fee=False, summary_unusable=True
            )
            == "deferred"
        ):
            return False
        self._gap_fee_deferrals.pop(exchange_oid, None)
        for fill in unmatched:
            fill_update = self._build_native_recovered_fill_update(exchange_oid, pending, fill)
            await self._process_execution(fill_update)
        return True

    async def _commit_native_recovered_fill_proof(
        self,
        pending: PendingOrderState,
        exchange_oid: str,
        venue_fills: list[KrakenFuturesOrderFill],
        target_filled: float,
    ) -> None:
        """Carry exact page-coverage proof onto ``pending`` once every fill is booked."""
        client_order_id = pending.request.client_order_id
        async with pending.fill_lock:
            if (
                self.pending_orders.get(client_order_id) is pending
                and all(self._has_published_exec_id(fill.fill_id, pending) for fill in venue_fills)
                and not pending.unpublished_fills
                and not self._has_unresolved_fill_frames(exchange_oid)
                and self._native_fills_match_total(
                    [],
                    target_filled,
                    prior_booked=pending.last_seen_cum_qty,
                    page_fill_count=len(venue_fills),
                )
            ):
                pending.last_seen_cum_qty = max(pending.last_seen_cum_qty, target_filled)
                pending.last_recorded_cum_qty = max(pending.last_recorded_cum_qty, target_filled)

    async def _recover_native_held_cancel_fills(
        self,
        pending: PendingOrderState,
        exchange_name: OrderExchange,
    ) -> None:
        """Recover missed fills for a held Kraken Futures cancel via exact venue fill records."""
        if not isinstance(self.exchange_client, KrakenFuturesExchangeClient):
            return
        exchange_oid = self._held_cancel_exchange_order_id(pending)
        if not exchange_oid:
            return
        target_filled = await self._prepare_native_held_cancel_target(
            pending, exchange_oid, exchange_name
        )
        if target_filled is None:
            return
        listed = await self._fetch_native_order_fills(
            self.exchange_client, exchange_oid, exchange_name
        )
        if listed is None or not listed.fills:
            return
        venue_fills = listed.fills
        unmatched = self._select_native_unmatched_fills(
            exchange_name, exchange_oid, pending, venue_fills, target_filled
        )
        if unmatched is None:
            return
        if not await self._replay_native_unmatched_fills(
            exchange_name, exchange_oid, pending, unmatched
        ):
            return
        await self._commit_native_recovered_fill_proof(
            pending, exchange_oid, venue_fills, target_filled
        )

    def _escalate_unbookable_cancel_fill(
        self, pending: PendingOrderState, exchange_name: OrderExchange
    ) -> None:
        """Raise one critical alert for a native cancel fill that no corrective can book.

        The order stays tracked and its terminal stays held: ending tracking
        would drop a fill the venue reported. An operator must book the fill
        from the venue's fill history.
        """
        client_order_id = pending.request.client_order_id
        if (
            pending.cancel_fill_escalated
            or self.pending_orders.get(client_order_id) is not pending
            or covers_fill_quantity(pending.last_seen_cum_qty, pending.cancel_reported_filled)
        ):
            return
        pending.cancel_fill_escalated = True
        logger.critical(
            f"[{exchange_name}] Native reconciliation cannot book the cancel fill of "
            f"{client_order_id}: the venue reported {pending.cancel_reported_filled} "
            f"filled but only {pending.last_seen_cum_qty} is booked, and native "
            f"inventory sends no corrective. The order stays tracked and its terminal "
            f"is held; operator attention required (docs/operations.md, unbookable "
            f"cancel fill)"
        )

    async def _retry_pending_reconciliation_work(self) -> None:
        """Retry durable work that previous order/recon paths left pending."""
        await self._retry_unresolved_fill_frames()
        for client_order_id in tuple(self._unhealed_accept_events):
            await self._retry_accept_event(client_order_id)

        for restore_public_id in tuple(self._pending_rejected_restores):
            await self._retry_rejected_restore(restore_public_id)

        for breaker_cid, breaker_entry in tuple(self.pending_orders.items()):
            if breaker_entry.breaker_open_pending:
                await self._retry_breaker_open(breaker_cid)

        for interlock_cid, interlock_entry in tuple(self.pending_orders.items()):
            if interlock_entry.interlock_blocked_pending:
                await self._retry_interlock_blocked(interlock_cid)

        for adopted_cid, adopted_entry in tuple(self.pending_orders.items()):
            if adopted_entry.adopted_accept_publish_pending:
                await self._retry_adopted_accept_publish(adopted_cid)

    async def _retry_adopted_accept_publish(self, client_order_id: str) -> None:
        """Retry a parked adoption-shaped ACCEPTED publish (#155).

        The adopted ACCEPTED frame is the running engine's ONLY re-arm
        signal, so a failed publish may not be dropped while this
        executor lives (an executor restart self-heals differently: the
        startup recovery republishes for every venue-verified-open
        recovered order). Success CLEARS the flag — periodic republish
        would keep refreshing the engine's in-flight window and starve
        the lazy timeout valve.
        """
        pending = self.pending_orders.get(client_order_id)
        if pending is None or not pending.adopted_accept_publish_pending:
            return
        published = await self._publish_order_status(
            pending.request,
            OrderEventEnum.ACCEPTED,
            pending.exchange_order_id,
            reason=_ADOPTED_REARM_REASON,
        )
        if published:
            pending.adopted_accept_publish_pending = False
            logger.info(
                f"[{self._get_exchange_name()}] parked adoption ACCEPTED publish "
                f"landed for {client_order_id} — engine re-arm signal delivered"
            )

    async def _resolve_ambiguous_reconciliation_batch(self, exchange_name: OrderExchange) -> None:
        """Resolve a fairness-capped slice of parked ambiguous orders."""
        ambiguous_budget = _AMBIGUOUS_VERIFY_PER_CYCLE_MAX
        ambiguous_cids = [
            cid
            for cid, entry in self.pending_orders.items()
            if not entry.exchange_order_id and entry.submit_ambiguous
        ]
        if ambiguous_cids:
            start = self._ambiguous_rotation_offset % len(ambiguous_cids)
            ambiguous_cids = ambiguous_cids[start:] + ambiguous_cids[:start]
            self._ambiguous_rotation_offset = start + min(ambiguous_budget, len(ambiguous_cids))
        for cid in ambiguous_cids[:ambiguous_budget]:
            entry = self.pending_orders.get(cid)
            if entry is None or entry.exchange_order_id or entry.lookup_lock.locked():
                continue
            await self._resolve_ambiguous_pending(entry)
        if len(ambiguous_cids) > ambiguous_budget:
            logger.info(
                f"[{exchange_name}] Recon: {len(ambiguous_cids) - ambiguous_budget} "
                f"parked ambiguous orders deferred to later cycles (fairness cap "
                f"{ambiguous_budget}/cycle)"
            )

    async def _finish_due_review(
        self, pending: PendingOrderState, exchange_name: OrderExchange
    ) -> None:
        """Close a reviewed order whose venue read gave no further evidence.

        Args:
            pending: Order that reconciliation has just read back.
            exchange_name: Executor exchange.
        """
        if pending.terminal_review_at is None:
            return
        if (cancel := pending.confirmed_requested_cancel) is not None:
            await self._finalize_successful_cancel(cancel, exchange_name)
        elif (terminal := pending.stream_terminal_pending) is not None:
            await self._process_execution(terminal)

    async def _repair_tracked_order_persistence(
        self,
        pending: PendingOrderState,
        exchange_name: OrderExchange,
        snapshot: ExchangeOrderSnapshot | None,
    ) -> None:
        """Repair missing ``orders`` IDs and retry execution backfill under ``fill_lock``."""
        if pending.db_order_id is not None and not pending.execution_backfill_pending:
            return
        async with pending.fill_lock:
            if pending.db_order_id is not None and not pending.execution_backfill_pending:
                return
            was_backfill_pending = pending.execution_backfill_pending
            if await self._ensure_order_row(pending, exchange_name, snapshot=snapshot):
                pending.execution_backfill_pending = not await self._backfill_missing_executions(
                    pending, exchange_name
                )
                if was_backfill_pending and not pending.execution_backfill_pending:
                    await self._sync_backfilled_order_filled_size(pending)

    async def _reconcile_tracked_orders(
        self,
        exchange_name: OrderExchange,
        exchange_by_id: dict[str, ExchangeOrderSnapshot],
    ) -> None:
        """Compare tracked orders against the exchange open-order snapshot."""
        for _eid, pending in tuple(self.pending_orders.items()):
            exchange_oid = pending.exchange_order_id
            if not exchange_oid or pending.awaiting_terminal_review():
                continue
            await self._repair_tracked_order_persistence(
                pending, exchange_name, exchange_by_id.get(exchange_oid)
            )

            if exchange_oid not in exchange_by_id:
                if await self._reconcile_disappeared_order(exchange_name, exchange_oid, pending):
                    await self._finish_due_review(pending, exchange_name)
            else:
                exchange_order = exchange_by_id[exchange_oid]
                await self._reconcile_fill_gap(exchange_name, exchange_oid, pending, exchange_order)

    async def _warn_on_balance_mismatches(self, exchange_name: OrderExchange) -> None:
        """Log reconciliation balance mismatches beyond the configured threshold."""
        exchange_client = self._require_exchange_client()
        with background_private_reads():
            balances = await exchange_client.get_balance()
        threshold = self.settings.recon_balance_threshold
        for currency, bal in balances.items():
            if abs(bal.free + bal.used - bal.total) > threshold:
                logger.warning(
                    f"[{exchange_name}] Recon: balance mismatch for {currency}: "
                    f"free={bal.free} used={bal.used} total={bal.total} "
                    f"(threshold={threshold})"
                )

    async def _resolve_ambiguous_pending(self, pending: PendingOrderState) -> None:
        """Run one recon-cycle verification round for a parked entry.

        Reuses the full bounded verification routine
        (``_verify_ambiguous_submit``) — the two-consecutive-absence
        rule needs multiple lookups anyway, and parked entries are rare
        enough that the extra seconds inside the 60s loop are
        acceptable. When the entry stays unresolved AND its UNKNOWN
        publish never confirmed (the park-time publish retries all
        failed), one publish retry per cycle keeps working toward
        holding the engine guard.

        No originating error is passed. The entry only reached this
        loop by parking, which means ``_record_submit_unknown`` already
        wrote the venue's own words to a durable
        ``order_submit_unknown`` row, so a rejection decided here loses
        no evidence — and this cycle runs on the recon task, minutes
        after the submit, where the conservative spacing costs nothing
        that the sequential command loop would feel.

        Args:
            pending: The parked ambiguous pending entry.
        """
        order = pending.request
        exchange_name = self._get_exchange_name()
        if await self._verify_ambiguous_submit(order, pending, None):
            logger.info(
                f"[{exchange_name}] Recon resolved parked ambiguous order {order.client_order_id}"
            )
            return
        if not pending.unknown_published:
            published = (
                await self._publish_order_status(order, OrderEventEnum.UNKNOWN)
                if pending.unknown_reason is None
                else await self._publish_order_status(
                    order, OrderEventEnum.UNKNOWN, reason=pending.unknown_reason
                )
            )
            if published:
                pending.unknown_published = True
        logger.warning(
            f"[{exchange_name}] Recon: order {order.client_order_id} still UNKNOWN "
            f"(venue verification pending) — retrying next cycle"
        )

    async def _adopt_ghost_orders(
        self,
        exchange_orders: list[ExchangeOrderSnapshot],
        adopted: set[str],
        pending_at_snapshot: set[str],
    ) -> None:
        """Reverse sweep: adopt open venue orders missing from pending_orders.

        The forward pass only checks pending entries against the venue;
        an open venue order with NO in-memory entry (executor restart,
        crash after send, redispatched frame processed by a previous
        incarnation) was previously ignored forever. For each such
        order: a strict command lookup attributes it — our wallet's
        create/submit command rebuilds the ORIGINAL request from the
        command row (snapshot-built requests would lose strategy_tag
        and corrupt shard attribution) and adopts via
        ``_adopt_found_order`` with watermarks seeded from durable fill
        evidence; another wallet's command is the owning executor's
        job; no command row at all means a foreign/manual order that
        must never be touched (one warning per cid, LRU-bounded). A
        durably REJECTED command found OPEN is the false-absence-reject
        healing valve: adopt AND restore the durable row to ACCEPTED;
        other terminal statuses refuse loudly. Cids that were pending
        when the venue snapshot was taken are skipped for the whole
        cycle — the snapshot is stale for them (a live fill may have
        popped the entry mid-cycle) and adopting from it would reset
        the fill watermark to zero and double-emit correctives.
        Adoptions are capped per cycle; the set shrinks as they land.

        Args:
            exchange_orders: The open-orders snapshot already fetched
                by the cycle.
            adopted: Cycle-shared set of adopted cids (the
                dispatched-verification sweep must not double-adopt).
            pending_at_snapshot: Cids pending when the snapshot was
                fetched.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return
        exchange_name = self._get_exchange_name()
        budget = _GHOST_ADOPT_PER_CYCLE_MAX
        for snapshot in exchange_orders:
            cid = snapshot.client_order_id
            if self._should_skip_ghost_snapshot(cid, adopted, pending_at_snapshot):
                continue
            if cid is None:
                raise RuntimeError("Ghost-order adoption requires client_order_id")
            if budget <= 0:
                logger.info(
                    f"[{exchange_name}] Recon: ghost-order adoptions deferred to later "
                    f"cycles (cap {_GHOST_ADOPT_PER_CYCLE_MAX}/cycle)"
                )
                return
            if await self._try_adopt_ghost_order(snapshot, cid, adopted, exchange_name):
                budget -= 1

    def _should_skip_ghost_snapshot(
        self,
        cid: str | None,
        adopted: set[str],
        pending_at_snapshot: set[str],
    ) -> bool:
        """Return whether an open venue snapshot is not a ghost adoption candidate."""
        if not cid or cid in self.pending_orders or cid in adopted:
            return True
        return cid in pending_at_snapshot or cid in self._ghost_foreign_warned

    async def _lookup_ghost_command(
        self,
        snapshot: ExchangeOrderSnapshot,
        cid: str,
        exchange_name: OrderExchange,
    ) -> tuple[TradeCommandRow | None, bool]:
        """Lookup the command row for a ghost snapshot, returning retryable failure state."""
        repository = self._require_sqlalchemy_repository()
        try:
            return (
                await repository.get_active_create_command_by_client_order_id(cid, exchange_name),
                False,
            )
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] Recon: command lookup failed for ghost order "
                f"{snapshot.id} (cid={cid}): {e} — retrying next cycle"
            )
            return None, True

    def _resolve_ghost_heal_mode(
        self,
        snapshot: ExchangeOrderSnapshot,
        cmd: TradeCommandRow,
        cid: str,
        exchange_name: OrderExchange,
    ) -> bool | None:
        """Return rejected-heal mode when a command row may be adopted."""
        if cmd["wallet_public_id"] != self.wallet_public_id:
            return None
        heal_rejected = cmd["status"] == TradeCommandStatusEnum.REJECTED.value
        if cmd["status"] in _COMMAND_TERMINAL_STATUSES and not heal_rejected:
            logger.warning(
                f"[{exchange_name}] Recon: venue order {snapshot.id} (cid={cid}) is "
                f"OPEN but its command {cmd['public_id']} is durably "
                f"{cmd['status']} — refusing to adopt a terminally-accounted "
                f"command; operator attention required"
            )
            return None
        return heal_rejected

    async def _try_adopt_ghost_order(
        self,
        snapshot: ExchangeOrderSnapshot,
        cid: str,
        adopted: set[str],
        exchange_name: OrderExchange,
    ) -> bool:
        """Attempt one ghost-order adoption and return whether the cycle budget was used."""
        cmd, retryable_lookup_failure = await self._lookup_ghost_command(
            snapshot, cid, exchange_name
        )
        if retryable_lookup_failure:
            return False
        if cmd is None:
            self._mark_unknown_ghost_order(snapshot, cid, exchange_name)
            return False
        heal_rejected = self._resolve_ghost_heal_mode(snapshot, cmd, cid, exchange_name)
        if heal_rejected is None:
            return False
        await self._consume_ghost_adoption_budget(
            snapshot, cid, cmd, heal_rejected, adopted, exchange_name
        )
        return True

    def _mark_unknown_ghost_order(
        self,
        snapshot: ExchangeOrderSnapshot,
        cid: str,
        exchange_name: OrderExchange,
    ) -> None:
        """Remember and log a venue order that has no command row."""
        self._mark_foreign_order_warned(cid)
        logger.warning(
            f"[{exchange_name}] Recon: open venue order {snapshot.id} "
            f"(cid={cid}) has NO command row — foreign/manual order, leaving "
            f"untouched"
        )

    async def _consume_ghost_adoption_budget(
        self,
        snapshot: ExchangeOrderSnapshot,
        cid: str,
        cmd: TradeCommandRow,
        heal_rejected: bool,
        adopted: set[str],
        exchange_name: OrderExchange,
    ) -> None:
        """Run adoption work after a command has consumed the cycle budget."""
        if cid in self.pending_orders or not self._can_address_snapshot(
            snapshot, cid, instrument=cmd["instrument"]
        ):
            return
        order = self._reconstruct_ghost_order(cmd, cid, exchange_name)
        if order is None:
            return
        pending = PendingOrderState(request=order)
        if not await self._repair_adopted_order_row(order, snapshot, pending):
            if pending.adoption_refused:
                await self._report_refused_ghost(order)
            return
        if not await self._seed_adoption_watermarks(pending, cid, exchange_order_id=snapshot.id):
            return
        self.pending_orders[cid] = pending
        logger.warning(
            f"[{exchange_name}] Recon: ADOPTING ghost venue order {snapshot.id} "
            f"(cid={cid}, command {cmd['public_id']}, status={snapshot.status}) — "
            f"open at the venue with no in-memory entry"
        )
        await self._adopt_found_order(order, pending, snapshot)
        adopted.add(cid)
        if heal_rejected:
            await self._queue_rejected_restore(cmd, snapshot.id)

    def _reconstruct_ghost_order(
        self,
        cmd: TradeCommandRow,
        cid: str,
        exchange_name: OrderExchange,
    ) -> OrderRequestData | None:
        """Rebuild the original dispatch payload for a ghost adoption."""
        try:
            return order_request_from_command(cmd)
        except Exception as e:
            logger.error(
                f"[{exchange_name}] Recon: command {cmd['public_id']} cannot be "
                f"reconstructed into a dispatch payload ({e}) — skipping adoption "
                f"of {cid}; operator attention required (vocabulary mismatch, see "
                f"the stop-order pipeline follow-up)"
            )
            return None

    async def _queue_rejected_restore(self, cmd: TradeCommandRow, exchange_order_id: str) -> None:
        """Queue and immediately retry a REJECTED command restore."""
        restore_cmd = dict(cmd)
        restore_cmd["exchange_order_id"] = exchange_order_id
        self._pending_rejected_restores[cmd["public_id"]] = cast(TradeCommandRow, restore_cmd)
        await self._retry_rejected_restore(cmd["public_id"])

    async def _repair_adopted_order_row(
        self,
        order: OrderRequestData,
        snapshot: ExchangeOrderSnapshot,
        pending: PendingOrderState,
    ) -> bool:
        """Ensure an adopted order has an active durable ``orders`` row.

        Coordinator restart recovery re-arms engine in-flight intent
        from ACTIVE order rows; the original post-accept row write is
        best-effort and can have failed (that failure is one of the
        ways an order becomes a ghost in the first place). Repairing
        the row at adoption time restores that recovery path and gives
        the pending entry its ``db_order_id``/``order_public_id`` so
        terminal status updates persist and the dual-plane watermark
        seeding (which needs the logical order identity for the
        executions read) can run. An existing row also supplies its filled
        quantity as the published total that seeding must explain.

        It never raises. What happens in each case:

        - No row exists: a new one is written, and adoption goes on even if
          that write fails. An order without a row has no booked fills.
        - The row can't be read, or its missing venue ID can't be stored:
          adoption waits for the next lookup. The row can have fills, and
          without them they would be booked a second time.
        - The row contradicts the venue: adoption is refused, and
          ``pending.adoption_refused`` tells the callers to alert the owner.

        Args:
            order: The reconstructed original request.
            snapshot: The venue snapshot for the adopted order.
            pending: The pending entry being adopted.

        Returns:
            True when adoption may go on, False when it has to wait or is refused.
        """
        pending.adoption_refused = False
        if self.exchange_client is None or not isinstance(self.repository, SQLAlchemyRepository):
            return True
        try:
            existing = await self.repository.get_order_identity_for_client_order_id(
                order.client_order_id,
                as_of=datetime.now(UTC),
                scope=OrderIdentityScope(
                    exchange=self._get_exchange_name(),
                    instrument=order.instrument,
                    mode=order.mode,
                    wallet_public_id=order.wallet_public_id or self.wallet_public_id,
                ),
            )
            if isinstance(existing, tuple):
                return await self._take_over_order_row(order, snapshot, pending, existing)
            if existing is not None:
                return False
        except Exception as e:
            logger.warning(
                f"[{self._get_exchange_name()}] Recon: the orders row of "
                f"{order.client_order_id} could not be read or repaired: {e} — adoption "
                f"waits for the next lookup, because the row can have booked fills"
            )
            return False
        await self._write_adopted_order_row(order, snapshot, pending)
        return True

    async def _take_over_order_row(
        self,
        order: OrderRequestData,
        snapshot: ExchangeOrderSnapshot,
        pending: PendingOrderState,
        existing: tuple[int, str, str | None, float, str, str | None],
    ) -> bool:
        """Bind an adopted order to its existing row, unless the row contradicts the venue.

        Args:
            order: The reconstructed original request.
            snapshot: The venue snapshot for the adopted order.
            pending: The pending entry being adopted.
            existing: Row ID, public ID, venue ID, filled quantity, status and
                error of the row.

        Returns:
            True when the row is bound. False when it contradicts the venue, or
            when its venue ID couldn't be stored.
        """
        db_order_id, order_public_id, venue_id, filled, existing_status, existing_error = existing
        if _is_usable_venue_order_id(venue_id) and venue_id != snapshot.id:
            logger.critical(
                f"[{self._get_exchange_name()}] Recon: refusing adoption of "
                f"{order.client_order_id} — existing orders row {db_order_id} "
                f"already carries usable exchange_order_id {venue_id!r} != "
                f"venue snapshot {snapshot.id!r}"
            )
            pending.adoption_refused = True
            return False
        if (
            existing_status.strip().lower() in _ORDER_TERMINAL_STATUSES
            and _classify_recovery_snapshot(snapshot) == "open"
        ):
            logger.critical(
                f"[{self._get_exchange_name()}] Recon: refusing to re-arm "
                f"{order.client_order_id} — existing orders row {db_order_id} "
                f"is terminal ({existing_status!r}) while venue snapshot "
                f"{snapshot.id} is open ({snapshot.status})"
            )
            pending.adoption_refused = True
            return False
        if not _is_usable_venue_order_id(venue_id):
            repaired = await self._repair_order_row_venue_id(
                db_order_id, existing_status, snapshot.id, existing_error
            )
            if repaired is None:
                return False
            db_order_id = repaired
        pending.db_order_id = db_order_id
        pending.order_public_id = order_public_id
        pending.published_total_record = filled
        return True

    async def _write_adopted_order_row(
        self,
        order: OrderRequestData,
        snapshot: ExchangeOrderSnapshot,
        pending: PendingOrderState,
    ) -> None:
        """Write the first row of an adopted order. A failure is only logged."""
        try:
            logged = await self._require_exchange_client()._log_order_to_db(
                _exchange_order_request_from_core(order, self.wallet_public_id),
                _first_order_row_snapshot(order, snapshot),
            )
            if isinstance(logged, tuple):
                pending.db_order_id, pending.order_public_id = logged
        except Exception as e:
            logger.warning(
                f"[{self._get_exchange_name()}] Recon: adopted-order row write failed "
                f"for {order.client_order_id}: {e} — adoption proceeds; the durable "
                f"row stays missing until the next adoption-path retry"
            )

    @cached_property
    def _refused_ghosts(self) -> OrderedDict[str, bool]:
        """Refused open orders, and whether the owner was alerted about each."""
        return OrderedDict()

    def _record_refused_ghost(self, cid: str, alerted: bool) -> None:
        """Record a refused ghost's alert state with the LRU bound."""
        self._refused_ghosts[cid] = alerted
        while len(self._refused_ghosts) > _GHOST_FOREIGN_WARNED_MAX:
            self._refused_ghosts.popitem(last=False)

    async def _report_refused_ghost(self, order: OrderRequestData) -> None:
        """Alert once that an open venue order contradicts our own row.

        The first refusal only counts, because a venue can list an order for a
        moment after its end. The next cycle alerts, and repeats a failed send.

        Args:
            order: The order request rebuilt from its command.
        """
        cid = order.client_order_id
        seen = cid in self._refused_ghosts
        if self._refused_ghosts.get(cid):
            return
        alerted = seen and await self._publish_order_status(
            order, OrderEventEnum.UNKNOWN, reason=ORDER_STATUS_REASON_ROW_CONFLICT
        )
        self._record_refused_ghost(cid, alerted)

    def _mark_foreign_order_warned(self, cid: str) -> None:
        """Record a warned foreign cid with an LRU bound on the set."""
        self._ghost_foreign_warned[cid] = None
        while len(self._ghost_foreign_warned) > _GHOST_FOREIGN_WARNED_MAX:
            self._ghost_foreign_warned.popitem(last=False)

    async def _seed_adoption_watermarks(
        self,
        pending: PendingOrderState,
        cid: str,
        *,
        exchange_order_id: str | None = None,
    ) -> bool:
        """Seed an adopted entry's watermarks with full dual-plane recovery rules.

        A fresh ``PendingOrderState`` starts every watermark at zero; if
        the order has durable fill history (a previous incarnation
        recorded fills before losing the entry), a zero watermark would
        make the next fill-gap pass re-record and re-emit the FULL venue
        cumulative — and the engine books corrective deltas, so an
        already-published fill re-emitted under a fresh recon exec id
        would DOUBLE exposure. Seeding from durable rows ALONE is the
        opposite failure: it marks recorded-but-unpublished fills (and
        their fees) as shown, silencing the fill-gap corrective that
        would deliver them. So adoption reuses the startup-recovery
        seeding verbatim (``_read_recovery_watermarks``): the committed
        quantity starts at the proven prefix, durable quantity at the
        durable max, published fees include all proven fills, and recorded
        fees come from deduped durable rows. The next fill-gap
        corrective then delivers any venue-ahead remainder WITH its fee.
        Requires the repaired ``order_public_id`` (the executions plane
        is keyed by it); FAIL-CLOSED without it or on a failed fill-row
        read — adopting at untrusted watermarks is the double-booking path.
        A failed executions read, an unproven prefix, or an order-row
        published total that the executions cannot explain adopts the order
        with fill recovery blocked, so it publishes nothing more.

        Args:
            pending: The freshly-built pending entry being adopted
                (row repair must have run first).
            cid: The order's client id.
            exchange_order_id: Verified venue order id from the adopted snapshot
                when available before tracking starts.

        Returns:
            True when the watermarks are trustworthy; False to defer
            the adoption to the next cycle.
        """
        if not isinstance(self.repository, SQLAlchemyRepository):
            return True
        exchange_name = self._get_exchange_name()
        if pending.order_public_id is None:
            logger.warning(
                f"[{exchange_name}] Recon: adoption of {cid} deferred — no orders-row "
                f"identity available for dual-plane watermark seeding (row repair "
                f"failed; retrying next cycle)"
            )
            return False
        seeds = await self._read_recovery_watermarks(
            cid,
            pending.order_public_id,
            OrderIdentityScope(
                exchange=exchange_name,
                instrument=pending.request.instrument,
                mode=pending.request.mode,
                wallet_public_id=pending.request.wallet_public_id or self.wallet_public_id,
                exchange_order_id=exchange_order_id or pending.exchange_order_id,
                instrument_public_id=pending.instrument_public_id,
                order_public_id=pending.order_public_id,
            ),
            pending.published_total_record,
        )
        if seeds is None:
            logger.warning(
                f"[{exchange_name}] Recon: durable watermark seed failed for {cid} — "
                f"deferring adoption to the next cycle (FAIL-CLOSED: a zero watermark "
                f"could double-book already-published fills)"
            )
            return False
        self._apply_recovery_watermarks(pending, seeds, exchange_name)
        return True

    async def _retry_rejected_restore(self, public_id: str) -> None:
        """Drive one queued REJECTED->ACCEPTED restore to completion.

        The false-absence-rejection heal must be retryable: the adopted
        order's cid is in ``pending_orders`` (so the ghost sweep will
        never revisit it) while a stale durably-REJECTED row would keep
        the lifecycle fold blind to it AND let the paired-leg backstop
        project a false terminal. The queue entry survives until the
        row's CURRENT status is verifiably no longer ``rejected``: a
        lost CAS alone is dropped only after a re-read confirms another
        writer moved the row; errors keep the entry queued for the next
        recon cycle (this sweep is DB-only and runs before venue calls).

        Args:
            public_id: Key into ``_pending_rejected_restores``.
        """
        cmd = self._pending_rejected_restores.get(public_id)
        if cmd is None or not isinstance(self.repository, SQLAlchemyRepository):
            return
        exchange_name = self._get_exchange_name()
        now = datetime.now(UTC)
        try:
            restored = await self.repository.advance_trade_command_lifecycle(
                public_id=public_id,
                expected_status=TradeCommandStatusEnum.REJECTED.value,
                new_status=TradeCommandStatusEnum.ACCEPTED.value,
                bus_time=now,
                session_id=cmd["session_id"],
                sequence_id=cmd["sequence_id"],
                acked_at=now,
                exchange_order_id=cmd["exchange_order_id"],
                last_error="restored from venue truth after false absence rejection",
                clear_terminal_at=True,
            )
            if not restored:
                current = await self.repository.get_current_trade_command_status(public_id)
                if current == TradeCommandStatusEnum.REJECTED.value:
                    logger.warning(
                        f"[{exchange_name}] Recon: restore CAS for {public_id} lost but "
                        f"the row is STILL rejected — retrying next cycle"
                    )
                    return
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] Recon: REJECTED->ACCEPTED restore failed for "
                f"{public_id}: {e} — retrying next cycle"
            )
            return
        self._pending_rejected_restores.pop(public_id, None)
        logger.warning(
            f"[{exchange_name}] Recon: command {public_id} was durably REJECTED but "
            f"the venue shows its order OPEN — durable status restored to ACCEPTED"
        )

    async def _verify_unresolved_dispatched(self, adopted: set[str]) -> None:
        """Venue-verify stale dispatched commands with no resolving evidence.

        The durable plane's work queue: active dispatched/
        direct_dispatched create/submit commands past
        ``_DISPATCHED_VERIFY_MIN_AGE_S`` whose cid has no resolving
        venue event (a lone ``order_submit_unknown`` does not resolve —
        restart-lost parked entries land exactly here, closing P0-1
        slice 7). Each gets a bounded ``find_order_by_client_id`` round,
        fairness-capped with index rotation like the parked-ambiguous
        pass. The per-cid absence counters of cids that left the
        candidate set are dropped (resolved elsewhere).

        Args:
            adopted: Cids adopted earlier this cycle (skip — their
                evidence row may not be visible to the query snapshot).
        """
        if not isinstance(self.repository, SQLAlchemyRepository) or self.exchange_client is None:
            return
        exchange_name = self._get_exchange_name()
        ttl = self._resolve_dispatch_ttl()
        allow_reject = ttl > 0
        min_age_s = max(_DISPATCHED_VERIFY_MIN_AGE_S, ttl * 2)
        cutoff = datetime.now(UTC) - timedelta(seconds=min_age_s)
        try:
            commands = await self.repository.get_unresolved_dispatched_commands(
                exchange_name, self.wallet_public_id, cutoff
            )
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] Recon: unresolved-dispatched query failed: {e} — "
                f"retrying next cycle"
            )
            return
        candidates = [
            cmd
            for cmd in commands
            if cmd["client_order_id"] not in self.pending_orders
            and cmd["client_order_id"] not in adopted
        ]
        candidate_cids = {cmd["client_order_id"] for cmd in candidates}
        for stale_cid in tuple(self._dispatched_absence_counts):
            if stale_cid not in candidate_cids:
                self._dispatched_absence_counts.pop(stale_cid, None)
        self._dispatched_unknown_published &= candidate_cids
        if not candidates:
            return
        budget = _DISPATCHED_VERIFY_PER_CYCLE_MAX
        start = self._dispatched_rotation_offset % len(candidates)
        rotated = candidates[start:] + candidates[:start]
        self._dispatched_rotation_offset = start + min(budget, len(rotated))
        for cmd in rotated[:budget]:
            await self._verify_one_dispatched_command(cmd, allow_reject=allow_reject)
        if len(rotated) > budget:
            logger.info(
                f"[{exchange_name}] Recon: {len(rotated) - budget} unresolved dispatched "
                f"commands deferred to later cycles (fairness cap {budget}/cycle)"
            )

    async def _verify_one_dispatched_command(
        self, cmd: TradeCommandRow, *, allow_reject: bool = True
    ) -> None:
        """Resolve one evidence-less dispatched command against venue truth.

        FOUND: rebuild the original request from the command row and
        adopt (covers executor-restart-lost parked UNKNOWN entries and
        crash-during-ambiguity — the DISPATCHED row is the durable
        intent, closing P0-1 open question 4). Authoritative absence
        twice in a row AND command younger than
        ``_ABSENCE_REJECT_MAX_AGE_S``: REJECT with publish-success-
        before-terminal-event semantics — the ``order_rejected`` row is
        written ONLY after a confirmed REJECTED publish, because a
        premature terminal row would exempt the command from this sweep
        (any-evidence rule) while the engine guard stays held forever.
        For an expired protective child, the fenced retirement and refusal
        let the plan recover even when the status publish is interrupted.
        Older commands get WARN-only escalation: venue closed-order
        lookback makes absence non-authoritative with age. Lookup
        errors leave the absence counter untouched.

        Args:
            cmd: The unresolved dispatched command row.
            allow_reject: False when the dispatch TTL is disabled — a
                frame can then be legitimately in flight at ANY age
                (nothing expires it), so absence may never auto-REJECT:
                a late frame arriving after the engine released intent
                would place an untracked order. The caller derives the
                sweep cutoff from the TTL for the same reason.
        """
        if self.exchange_client is None:
            return
        exchange_name = self._get_exchange_name()
        cid = cmd["client_order_id"]
        snapshot, lookup_finished = await self._lookup_dispatched_snapshot(cmd, cid, exchange_name)
        order = self._reconstruct_dispatched_order(cmd, cid, exchange_name)
        if order is None:
            return
        if lookup_finished:
            await self._report_dispatched_unknown(cmd, order)
            return
        if snapshot is not None:
            await self._adopt_dispatched_snapshot(cmd, order, snapshot, cid, exchange_name)
            return
        if await self._refuse_inconsistent_command_material(order):
            await self._report_dispatched_unknown(cmd, order)
            return
        await self._handle_absent_dispatched_command(
            cmd, order, cid, allow_reject=allow_reject, exchange_name=exchange_name
        )

    async def _lookup_dispatched_snapshot(
        self,
        cmd: TradeCommandRow,
        cid: str,
        exchange_name: OrderExchange,
    ) -> tuple[ExchangeOrderSnapshot | None, bool]:
        """Lookup a dispatched command by client id and classify terminal lookup states."""
        exchange_client = self._require_exchange_client()
        try:
            async with asyncio.timeout(_AMBIGUOUS_VERIFY_TIMEOUT_S):
                snapshot = await exchange_client.find_order_by_client_id(cid, cmd["instrument"])
        except NotImplementedError:
            if not self._verify_unsupported_logged:
                self._verify_unsupported_logged = True
                logger.info(
                    f"[{exchange_name}] venue cannot verify orders by client id — "
                    f"dispatched-command verification skipped (park-only default)"
                )
            return None, True
        except Exception as e:
            logger.warning(
                f"[{exchange_name}] Recon: dispatched-command verification failed for "
                f"{cid}: {e} — retrying next cycle"
            )
            return None, True
        return snapshot, False

    def _reconstruct_dispatched_order(
        self,
        cmd: TradeCommandRow,
        cid: str,
        exchange_name: OrderExchange,
    ) -> OrderRequestData | None:
        """Rebuild the original dispatch payload for a dispatched-command verification."""
        try:
            return order_request_from_command(cmd)
        except Exception as e:
            logger.error(
                f"[{exchange_name}] Recon: command {cmd['public_id']} cannot be "
                f"reconstructed into a dispatch payload ({e}) — skipping verification "
                f"actions for {cid}; operator attention required (vocabulary mismatch, "
                f"see the stop-order pipeline follow-up)"
            )
            return None

    async def _adopt_dispatched_snapshot(
        self,
        cmd: TradeCommandRow,
        order: OrderRequestData,
        snapshot: ExchangeOrderSnapshot,
        cid: str,
        exchange_name: OrderExchange,
    ) -> None:
        """Adopt an unresolved dispatched command that venue lookup found."""
        self._dispatched_absence_counts.pop(cid, None)
        if cid in self.pending_orders:
            return
        if not self._can_address_snapshot(snapshot, cid, instrument=order.instrument):
            await self._report_dispatched_unknown(cmd, order)
            return
        pending = PendingOrderState(request=order)
        if not await self._repair_adopted_order_row(order, snapshot, pending):
            if pending.adoption_refused:
                await self._report_dispatched_unknown(
                    cmd, order, reason=ORDER_STATUS_REASON_ROW_CONFLICT
                )
            return
        if not await self._seed_adoption_watermarks(pending, cid, exchange_order_id=snapshot.id):
            return
        self.pending_orders[cid] = pending
        logger.warning(
            f"[{exchange_name}] Recon: unresolved DISPATCHED command "
            f"{cmd['public_id']} FOUND on venue as {snapshot.id} "
            f"(status={snapshot.status}) — adopting"
        )
        await self._adopt_found_order(order, pending, snapshot)

    async def _handle_absent_dispatched_command(
        self,
        cmd: TradeCommandRow,
        order: OrderRequestData,
        cid: str,
        *,
        allow_reject: bool,
        exchange_name: OrderExchange,
    ) -> None:
        """Advance absence evidence and optionally reject an unresolved command."""
        count = self._dispatched_absence_counts.get(cid, 0) + 1
        self._dispatched_absence_counts[cid] = count
        if count < 2:
            return
        if not allow_reject:
            logger.warning(
                f"[{exchange_name}] Recon: command {cmd['public_id']} verified absent "
                f"x{count} but the dispatch TTL is disabled — a frame may still be in "
                f"flight at any age, NOT auto-rejecting; operator attention required"
            )
            await self._report_dispatched_unknown(cmd, order)
            return
        age_s = (datetime.now(UTC) - cmd["created_at"]).total_seconds()
        if age_s >= _ABSENCE_REJECT_MAX_AGE_S:
            logger.warning(
                f"[{exchange_name}] Recon: command {cmd['public_id']} verified absent "
                f"x{count} but is {age_s:.0f}s old — venue closed-order lookback makes "
                f"absence non-authoritative; NOT auto-rejecting, operator attention "
                f"required"
            )
            await self._report_dispatched_unknown(cmd, order)
            return
        await self._reject_absent_dispatched_command(cmd, order, cid, exchange_name, count)

    async def _report_dispatched_unknown(
        self, cmd: TradeCommandRow, order: OrderRequestData, *, reason: str | None = None
    ) -> None:
        """Alert once that a dispatched command could not be settled.

        The process that sent the order may have died after its early
        ``unknown``, which holds the engine's guard and alerts nobody. Without
        this event the engine would wait in silence. A failed send is repeated
        in the next cycle.

        Args:
            cmd: The unresolved command.
            order: The order request rebuilt from it.
            reason: Why it could not be settled, when more is known than silence.
        """
        cid = order.client_order_id
        age_s = (datetime.now(UTC) - cmd["created_at"]).total_seconds()
        is_row_conflict = reason == ORDER_STATUS_REASON_ROW_CONFLICT
        if age_s >= _DISPATCHED_ALERT_MAX_AGE_S:
            return
        if is_row_conflict:
            if self._refused_ghosts.get(cid):
                return
        elif cid in self._dispatched_unknown_published:
            return
        published = (
            await self._publish_order_status(order, OrderEventEnum.UNKNOWN)
            if reason is None
            else await self._publish_order_status(order, OrderEventEnum.UNKNOWN, reason=reason)
        )
        if published:
            if is_row_conflict:
                self._record_refused_ghost(cid, True)
            else:
                self._dispatched_unknown_published.add(cid)

    async def _reject_absent_dispatched_command(
        self,
        cmd: TradeCommandRow,
        order: OrderRequestData,
        cid: str,
        exchange_name: OrderExchange,
        count: int,
    ) -> None:
        """Retire a protective child or publish a verified-absent rejection."""
        if await self._disposition_stale_protective_child(order, command=cmd):
            return
        if not await self._publish_order_status(order, OrderEventEnum.REJECTED):
            logger.warning(
                f"[{exchange_name}] Recon: REJECTED publish failed for {cid} — keeping "
                f"absence state and retrying next cycle (a terminal event before a "
                f"confirmed publish would strand the engine guard)"
            )
            return
        try:
            await self._record_venue_event(
                {
                    "event_type": "order_rejected",
                    "exchange_name": exchange_name,
                    "instrument": cmd["instrument"],
                    "client_order_id": cid,
                    "side": cmd["side"],
                    "error": "dispatched command verified absent on venue (2 consecutive)",
                    "strategy_tag": order.strategy_tag,
                }
            )
        except Exception:
            logger.warning(
                f"[{exchange_name}] Recon: order_rejected venue event failed for {cid} "
                f"after a confirmed REJECTED publish — the sweep re-verifies next cycle "
                f"and re-records (duplicate REJECTED publishes are engine-idempotent)"
            )
            return
        self._dispatched_absence_counts.pop(cid, None)
        logger.warning(
            f"[{exchange_name}] Recon: REJECTED dispatched command {cmd['public_id']} "
            f"({cid}) — venue verified absent twice, engine intent released"
        )

    async def _retry_accept_event(self, client_order_id: str) -> None:
        """Retry the durable order_accepted write for an accepted order.

        Heals the row whose write failed during acceptance
        finalization; the order is live (or by now terminal) and was
        already published ACCEPTED, so only the durable side needs
        repair. The retry state lives in ``_unhealed_accept_events`` on
        the executor — NOT on the pending entry — so a terminal fill or
        cancel popping the entry before the write sticks cannot lose
        the retry. Before re-inserting, a durable probe checks whether
        the supposedly-failed write actually committed (a
        timeout-after-commit race used to produce known-benign
        duplicate accept rows): an existing row heals without writing.
        Failure of the probe or the write keeps the event queued for
        the next cycle.

        Args:
            client_order_id: Key into ``_unhealed_accept_events``.
        """
        exchange_name = self._get_exchange_name()
        accept_event = self._unhealed_accept_events.get(client_order_id)
        if accept_event is None:
            return
        try:
            already_durable = isinstance(
                self.repository, SQLAlchemyRepository
            ) and await self.repository.has_venue_event(
                self._delivery_identity(client_order_id), "order_accepted"
            )
            if not already_durable:
                await self._record_venue_event(accept_event)
        except Exception:
            logger.warning(
                f"[{exchange_name}] Recon: order_accepted venue event still failing "
                f"for {client_order_id} — retrying next cycle"
            )
            return
        self._unhealed_accept_events.pop(client_order_id, None)
        pending = self.pending_orders.get(client_order_id)
        if pending is not None:
            pending.accept_event_pending = False
        if already_durable:
            logger.info(
                f"[{exchange_name}] Recon: order_accepted for {client_order_id} was "
                f"already durable (write committed despite the reported failure) — "
                f"healed without inserting a duplicate"
            )
        else:
            logger.info(
                f"[{exchange_name}] Recon healed the durable order_accepted event for "
                f"{client_order_id}"
            )

    async def _reconcile_disappeared_order(
        self,
        exchange_name: str,
        exchange_oid: str,
        pending: PendingOrderState,
    ) -> bool:
        """Handle an order absent from the open-orders snapshot.

        Attempt the missing fill even for an already confirmed quantity.
        A covered snapshot adds no terminal evidence and cannot substitute
        for a private stream confirmation.

        Args:
            exchange_name: Exchange identifier for logging.
            exchange_oid: Venue-assigned order id.
            pending: Tracked state of the disappeared order.

        Returns:
            False while the order must stay tracked, so a due review may not
            close it: the venue has not called it final, its fill is not booked
            yet, or a failed read may still be retried.
        """
        self._require_exchange_client()
        try:
            snapshot = await self._get_order_for_expected_amount(
                exchange_oid,
                pending.request.instrument,
                float(pending.request.quantity),
            )
        except Exception:
            logger.warning(
                f"[{exchange_name}] Recon: get_order failed for {exchange_oid}, skipping this cycle"
            )
            return not pending.may_retry_review_read()

        if snapshot.status not in (
            ExchangeOrderStatusEnum.CLOSED,
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.EXPIRED,
        ):
            logger.info(
                f"[{exchange_name}] Recon: order {exchange_oid} not in open list "
                f"but status={snapshot.status}, deferring"
            )
            pending.forget_inferred_fill()
            return False
        if self._end_needs_review(snapshot) and await self._review_unproven_end(
            exchange_oid, pending, snapshot
        ):
            return False

        if (
            not self._corrective_committed(pending, snapshot)
            or pending.recovery_blocked is not None
            or pending.unpublished_fills
            or self._has_unresolved_fill_frames(exchange_oid)
        ):
            gap_result = await self._reconcile_fill_gap(
                exchange_name, exchange_oid, pending, snapshot
            )
            if gap_result == "deferred":
                logger.warning(
                    f"[{exchange_name}] Recon: terminal for {exchange_oid} HELD — the "
                    f"fill-gap corrective deferred (a transient fee-source failure or a "
                    f"blocked fill recovery) and the terminal would pop the entry "
                    f"before the retry"
                )
                await self._hold_for_reported_fill(pending, snapshot)
                return False

        if self.pending_orders.get(pending.request.client_order_id) is not pending:
            return True
        if pending.execution_backfill_pending:
            logger.warning(
                f"[{exchange_name}] Recon: terminal for {exchange_oid} HELD — "
                "durable executions backfill is still pending"
            )
            return False
        await self._emit_disappeared_terminal(exchange_name, exchange_oid, pending, snapshot)
        return True

    async def _note_inferred_end(
        self,
        pending: PendingOrderState,
        snapshot: ExchangeOrderSnapshot,
        exchange_name: OrderExchange,
    ) -> None:
        """Take an inferred final fill as reported, or as proven once all evidence agrees.

        It is proven only when an earlier read showed the same quantity, every
        fill in the venue's list is booked under its own id, nothing else is
        booked, and no earlier report was higher. Otherwise the stream has seen
        a fill that the list lacks, or the other way round, and the review goes
        on. The last two checks run under the lock, because a fill or a cancel
        can arrive while the list is read. An order that was closed meanwhile is
        left alone, so that a later higher report can still reopen it.

        Args:
            pending: Tracked order whose ``fill_lock`` the caller doesn't hold.
            snapshot: Venue read whose end is only inferred from the fills.
            exchange_name: Executor exchange.
        """
        filled = snapshot.filled
        listed = (
            await self._listed_fills_are_booked(pending, snapshot.id, filled, exchange_name)
            if pending.repeats_inferred_fill(filled)
            else False
        )
        async with pending.fill_lock:
            if self.pending_orders.get(pending.request.client_order_id) is not pending:
                return
            proven = (
                listed
                and covers_fill_quantity(filled, pending.cancel_unproven_filled)
                and self._native_fills_match_total(
                    [], filled, prior_booked=pending.last_seen_cum_qty
                )
            )
            self._update_cancel_fill_floor(
                pending, reported_filled=filled, proven_filled=filled if proven else None
            )

    async def _listed_fills_are_booked(
        self,
        pending: PendingOrderState,
        exchange_oid: str,
        filled: float,
        exchange_name: OrderExchange,
    ) -> bool:
        """Check that the venue's fills add up to ``filled`` and are all booked by id."""
        client = cast(KrakenFuturesExchangeClient, self.exchange_client)
        listed = await self._fetch_native_order_fills(client, exchange_oid, exchange_name)
        return (
            listed is not None
            and listed.complete
            and self._native_fills_match_total(listed.fills, filled)
            and all(self._has_published_exec_id(fill.fill_id, pending) for fill in listed.fills)
        )

    def _is_unproven_native_cancel(self, snapshot: ExchangeOrderSnapshot) -> bool:
        """Say whether Kraken Futures calls an order cancelled without proving its fill."""
        return (
            isinstance(self.exchange_client, KrakenFuturesExchangeClient)
            and snapshot.status == ExchangeOrderStatusEnum.CANCELED
            and not getattr(snapshot, "filled_reported", True)
        )

    def _end_needs_review(self, snapshot: ExchangeOrderSnapshot) -> bool:
        """Say whether a venue read shows an end without proving the final fill.

        Kraken Futures can leave the filled quantity of a cancelled order empty,
        or state one that contradicts the size of the order. Such a number is no
        evidence, so the end is treated like one that is only inferred from the
        fills.
        """
        return _is_inferred_end(snapshot) or self._is_unproven_native_cancel(snapshot)

    async def _review_unproven_end(
        self,
        exchange_oid: str,
        pending: PendingOrderState,
        snapshot: ExchangeOrderSnapshot,
    ) -> bool:
        """Keep an order whose final fill isn't proven until a later read settles it.

        The terminal is recorded without a quantity, so a restart restores the
        review instead of losing the end of the order. The visible part is
        booked under the venue's own fill ids, so a late fill can be told apart.

        Args:
            exchange_oid: Venue-assigned order id.
            pending: Tracked order that the venue no longer lists as open.
            snapshot: Venue read whose end is inferred from the fills, or a
                cancel without a proven quantity.

        Returns:
            True when nothing may close the order now: its review goes on, or
            the stream has already closed it.
        """
        exchange_name = self._get_exchange_name()
        if not await self._may_review_end(pending, exchange_name):
            return False
        pending.start_native_review()
        if _is_inferred_end(snapshot):
            await self._note_inferred_end(pending, snapshot, exchange_name)
        async with pending.fill_lock:
            if self.pending_orders.get(pending.request.client_order_id) is not pending:
                return True
            self._update_cancel_fill_floor(
                pending, reported_filled=snapshot.filled, proven_filled=None
            )
            terminal = self._disappeared_terminal(exchange_oid, pending, snapshot)
            pending.remember_terminal(terminal, private_stream=False)
            await self._record_or_hold_order_terminal(
                pending.request.client_order_id,
                self._order_terminal_params(
                    _OrderTerminalSpec(
                        exchange_name=exchange_name,
                        instrument=pending.request.instrument,
                        exchange_order_id=exchange_oid,
                        client_order_id=pending.request.client_order_id,
                        status="canceled",
                        proven_cum=None,
                    )
                ),
                pending,
                exchange_name,
            )
        await self._recover_native_held_cancel_fills(pending, exchange_name)
        await self._keep_open_reported_fill(pending, exchange_name)
        return True

    async def _hold_for_reported_fill(
        self, pending: PendingOrderState, snapshot: ExchangeOrderSnapshot
    ) -> None:
        """Hold a confirmed terminal until the fill that the venue reports is booked.

        Without this a repeated cancel reply or stream frame that states no
        quantity could close the order before the deferred booking runs. An
        order that was closed during the read is left alone, so that a later
        report can still reopen it. A contradictory quantity of a Kraken Futures
        cancel proves nothing, but it holds the order as well.

        Args:
            pending: Tracked order with a requested cancel or stream terminal.
            snapshot: Venue read whose filled quantity is not booked yet.
        """
        reported = getattr(snapshot, "filled_reported", True)
        if not (reported or self._is_unproven_native_cancel(snapshot)) or (
            pending.confirmed_requested_cancel is None and pending.stream_terminal_pending is None
        ):
            return
        async with pending.fill_lock:
            if self.pending_orders.get(pending.request.client_order_id) is not pending:
                return
            self._update_cancel_fill_floor(
                pending,
                reported_filled=snapshot.filled,
                proven_filled=_proven_cancelled_fill(snapshot),
            )

    async def _emit_disappeared_terminal(
        self,
        exchange_name: str,
        exchange_oid: str,
        pending: PendingOrderState,
        snapshot: ExchangeOrderSnapshot,
    ) -> None:
        """Emit the synthetic terminal execution for a venue-terminal order.

        Maps the venue's terminal status to the matching ExecType and
        routes a synthetic terminal ExecutionUpdate through the normal
        execution pipeline (status projection, lifecycle pop). Extracted
        from :meth:`_reconcile_disappeared_order` so recovery-time
        terminal handling can reuse the exact same emission path. A blocked
        row projection already logged its fault and can re-enter every cycle.

        Args:
            exchange_name: Exchange identifier for logging.
            exchange_oid: Venue-assigned order id.
            pending: Tracked state of the disappeared order.
            snapshot: Venue order snapshot with a terminal status.
        """
        terminal = self._disappeared_terminal(exchange_oid, pending, snapshot)
        if pending.terminal_row_projection != "blocked":
            logger.warning(
                f"[{exchange_name}] Recon: order {exchange_oid} "
                f"disappeared (status={snapshot.status}), "
                f"emitting terminal={terminal.exec_type}"
            )
        await self._process_execution(terminal)

    @staticmethod
    def _disappeared_terminal(
        exchange_oid: str, pending: PendingOrderState, snapshot: ExchangeOrderSnapshot
    ) -> _SyntheticTerminal:
        """Build the synthetic terminal for an order that the venue calls final.

        Args:
            exchange_oid: Venue-assigned order id.
            pending: Tracked state of the disappeared order.
            snapshot: Venue order snapshot with a terminal status.

        Returns:
            The terminal, with the final fill only if the venue proved it.
        """
        terminal_type: ExecType
        terminal_status: ExchangeOrderStatusEnum
        if snapshot.status == ExchangeOrderStatusEnum.CLOSED:
            terminal_type = "filled"
            terminal_status = ExchangeOrderStatusEnum.CLOSED
        elif snapshot.status == ExchangeOrderStatusEnum.EXPIRED:
            terminal_type = "expired"
            terminal_status = ExchangeOrderStatusEnum.EXPIRED
        else:
            terminal_type = "canceled"
            terminal_status = ExchangeOrderStatusEnum.CANCELED
        proven_cum = (
            _proven_cancelled_fill(snapshot) if terminal_type in ("canceled", "expired") else None
        )
        return _SyntheticTerminal(
            order_id=exchange_oid,
            exec_type=terminal_type,
            symbol=pending.request.instrument,
            side=OrderSideEnum(pending.request.side),
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=terminal_status,
            cum_qty=proven_cum,
            timestamp=datetime.now(UTC),
        )

    @staticmethod
    def _snapshot_has_fee(exchange_order: ExchangeOrderSnapshot) -> bool:
        """Return whether an exchange snapshot carries usable cumulative fee fields."""
        return bool(
            getattr(exchange_order, "fee", None) and getattr(exchange_order, "fee_currency", None)
        )

    @staticmethod
    def _needs_fill_summary(fill_price: float | None, snapshot_has_fee: bool) -> bool:
        """Return whether a venue fill-summary lookup can improve the corrective."""
        return fill_price is None or not snapshot_has_fee

    def _fill_summary_source_is_implemented(self) -> bool:
        """Return whether the exchange client advertises a real fills source."""
        return self.exchange_client is not None and bool(
            getattr(self.exchange_client, "supports_fill_summary", False)
        )

    async def _fetch_order_fill_summary(
        self, exchange_name: str, exchange_oid: str
    ) -> tuple[OrderFillSummary | None, bool]:
        """Fetch a per-order fill summary and classify lookup failures."""
        exchange_client = self._require_exchange_client()
        try:
            return await exchange_client.get_order_fill_summary(exchange_oid), False
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Recon: fill-summary lookup failed for "
                f"{exchange_oid}, treating as unresolved: {exc}"
            )
            return None, True

    def _resolve_summary_coverage(
        self,
        exchange_name: str,
        exchange_oid: str,
        exchange_order: ExchangeOrderSnapshot,
        fill_price: float | None,
        summary: OrderFillSummary,
    ) -> _FillSummaryResolution:
        """Accept only whole-order fill-summary coverage."""
        if summary.covered_qty >= exchange_order.filled * (1.0 - 1e-6):
            resolved_price = summary.vwap if fill_price is None else fill_price
            return _FillSummaryResolution(
                fill_price=resolved_price,
                summary=summary,
                summary_unusable=False,
            )
        logger.warning(
            f"[{exchange_name}] Recon: fills page for {exchange_oid} "
            f"covers only {summary.covered_qty} of "
            f"{exchange_order.filled}, refusing a partial-page aggregate"
        )
        return _FillSummaryResolution(
            fill_price=fill_price,
            summary=None,
            summary_unusable=True,
        )

    async def _resolve_fill_summary(
        self,
        exchange_name: str,
        exchange_oid: str,
        exchange_order: ExchangeOrderSnapshot,
        fill_price: float | None,
        snapshot_has_fee: bool,
    ) -> _FillSummaryResolution:
        """Resolve optional fill-summary data for a corrective fill."""
        if not self._needs_fill_summary(fill_price, snapshot_has_fee):
            return _FillSummaryResolution(fill_price, None, False)
        if self.exchange_client is None:
            return _FillSummaryResolution(fill_price, None, False)
        summary, lookup_failed = await self._fetch_order_fill_summary(exchange_name, exchange_oid)
        if lookup_failed:
            return _FillSummaryResolution(fill_price, None, True)
        if summary is None:
            return _FillSummaryResolution(
                fill_price,
                None,
                self._fill_summary_source_is_implemented(),
            )
        return self._resolve_summary_coverage(
            exchange_name,
            exchange_oid,
            exchange_order,
            fill_price,
            summary,
        )

    def _gap_is_closed(
        self, exchange_oid: str, pending: PendingOrderState, exchange_order: ExchangeOrderSnapshot
    ) -> bool:
        """Tell whether everything is booked, and forget the waiting cycles of the order then."""
        if not self._corrective_committed(pending, exchange_order):
            return False
        self._gap_fee_deferrals.pop(exchange_oid, None)
        return True

    def _waits_for_newer_snapshot(
        self,
        exchange_name: str,
        exchange_oid: str,
        exchange_order: ExchangeOrderSnapshot,
        resolution: _FillSummaryResolution,
    ) -> bool:
        """Let the next cycle price an order that filled further while it was read.

        The fills are read after the snapshot. If they cover more, their average
        belongs to a larger quantity, and the limit is the only other price. The
        next cycle reads both again. After ``_GAP_LATER_FILLS_MAX`` cycles the
        quantity is booked at the limit, because a right position matters more
        than its price. An order without a limit has only that average, so it
        never waits.

        Args:
            exchange_name: Venue name for the log.
            exchange_oid: Exchange-assigned order ID.
            exchange_order: The venue's snapshot of the order.
            resolution: Price of the snapshot and the summary of its fills, if read.

        Returns:
            True while the correction should wait.
        """
        summary = resolution.summary
        if (
            summary is None
            or exchange_order.price is None
            or is_positive_finite(exchange_order.average_price)
            or summary.covered_qty <= exchange_order.filled * (1.0 + 1e-6)
        ):
            return False
        waited = self._gap_fee_deferrals.get(exchange_oid, 0)
        if waited >= _GAP_LATER_FILLS_MAX:
            return False
        self._gap_fee_deferrals[exchange_oid] = waited + 1
        logger.warning(
            f"[{exchange_name}] Recon: the fills of {exchange_oid} cover {summary.covered_qty}, its "
            f"snapshot only {exchange_order.filled}, pricing the gap in the next cycle"
        )
        return True

    async def _corrective_price(
        self,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
        gap: float,
        resolution: _FillSummaryResolution,
    ) -> float | None:
        """Price exactly the part of an order that a corrective still has to book.

        The venue's average over the whole order counts, not its limit, because a
        limit order often fills at a better price. The summary of the fills can
        stand in for the average. It is read later than the snapshot, so it only
        counts while it covers the same quantity. Fills that are booked already
        take their own amount out of that average, so the rest gets what was paid
        for it. If the booked amount can't be proven, or leaves a price far from
        the average, the average itself is the closest honest price.

        Args:
            pending: Local state of the order.
            exchange_order: The venue's snapshot of the order.
            gap: Quantity that the venue filled and that isn't booked.
            resolution: Price of the snapshot and the summary of its fills, if read.

        Returns:
            The price of the missing part. The snapshot's own price when the venue
            reports no usable average, and None when it has none either.
        """
        average, summary = exchange_order.average_price, resolution.summary
        if (
            not is_positive_finite(average)
            and summary is not None
            and math.isclose(summary.covered_qty, exchange_order.filled, rel_tol=1e-6)
        ):
            average = summary.vwap
        if not is_positive_finite(average):
            return resolution.fill_price
        booked = await self._booked_amount(pending, exchange_order.filled - gap)
        if booked is None:
            return average
        price = (average * exchange_order.filled - booked) / gap
        if abs(price - average) <= average * _CORRECTIVE_PRICE_TOLERANCE:
            return price
        return average

    async def _booked_amount(self, pending: PendingOrderState, quantity: float) -> float | None:
        """Sum what the stored fills of an order cost, in its quote currency.

        Args:
            pending: Local state of the order.
            quantity: Quantity that counts as booked.

        Returns:
            The amount, or None when nothing is booked, the read fails, or the
            stored fills don't add up to ``quantity``.
        """
        if quantity <= 0 or pending.order_public_id is None:
            return None
        try:
            async with asyncio.timeout(_RECOVERY_PROOF_READ_TIMEOUT_S):
                fills = await self._require_repository().get_executions_for_order(
                    pending.order_public_id, datetime.now(UTC), clock_free=True
                )
            stored = sum(fill["size"] for fill in fills)
            amount = sum(fill["size"] * fill["price"] for fill in fills)
        except Exception as exc:
            logger.warning(
                f"[{self._get_exchange_name()}] Recon: the booked fills of "
                f"{pending.request.client_order_id} are unreadable, using the average price of "
                f"the whole order: {exc!r}"
            )
            return None
        if math.isclose(stored, quantity, rel_tol=1e-6):
            return amount
        logger.warning(
            f"[{self._get_exchange_name()}] Recon: the booked fills of "
            f"{pending.request.client_order_id} add up to {stored}, not to {quantity}, using the "
            f"average price of the whole order"
        )
        return None

    def _maybe_defer_fee_source(
        self,
        exchange_name: str,
        exchange_oid: str,
        snapshot_has_fee: bool,
        summary_unusable: bool,
    ) -> _GapResult | None:
        """Return a deferral result when fee evidence is temporarily unusable."""
        if snapshot_has_fee or not summary_unusable:
            return None
        deferral_count = self._gap_fee_deferrals.get(exchange_oid, 0) + 1
        if deferral_count <= _GAP_FEE_DEFERRAL_MAX:
            self._gap_fee_deferrals[exchange_oid] = deferral_count
            logger.warning(
                f"[{exchange_name}] Recon: deferring the corrective for "
                f"{exchange_oid} ({deferral_count}/{_GAP_FEE_DEFERRAL_MAX}) — the "
                f"fee source is unavailable (failed lookup, partial fills page, "
                f"or an implemented source with no usable rows) and the "
                f"corrective's stable exec id would freeze a fee-less emission; "
                f"retrying next cycle"
            )
            return "deferred"
        self._gap_fee_deferrals.pop(exchange_oid, None)
        logger.critical(
            f"[{exchange_name}] Recon: fee source for {exchange_oid} stayed "
            f"unavailable for {_GAP_FEE_DEFERRAL_MAX} cycles (fills page likely "
            f"aged out) — emitting the corrective FEE-LESS so the terminal can "
            f"project; reconcile the fee manually against the venue's fill "
            f"history"
        )
        return None

    @staticmethod
    def _corrective_fill_timestamp(exchange_order: ExchangeOrderSnapshot) -> datetime:
        """Return the timestamp to stamp on a corrective execution."""
        snapshot_ts = getattr(exchange_order, "timestamp", None)
        if snapshot_ts:
            return datetime.fromtimestamp(snapshot_ts, tz=UTC)
        return datetime.now(UTC)

    def _build_corrective_fill(
        self,
        exchange_oid: str,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
        gap: float,
        fill_price: float,
        summary: OrderFillSummary | None,
    ) -> ExecutionUpdate:
        """Build the corrective fill update after price and fee decisions."""
        cum_fee, cum_fee_currency = self._corrective_fees(exchange_order, summary)
        return ExecutionUpdate(
            order_id=exchange_oid,
            exec_type="trade",
            symbol=pending.request.instrument,
            side=OrderSideEnum(pending.request.side),
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=self._corrective_fill_timestamp(exchange_order),
            cum_qty=exchange_order.filled,
            last_qty=gap,
            last_price=fill_price,
            exec_id=f"{CORRECTIVE_EXEC_ID_PREFIX}{exchange_oid}-c{exchange_order.filled!r}",
            cum_fee=cum_fee,
            cum_fee_currency=cum_fee_currency,
        )

    @staticmethod
    def _corrective_committed(
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
    ) -> bool:
        """Return whether the committed fill watermark covers a proven venue cumulative."""
        if getattr(exchange_order, "status", None) in (
            ExchangeOrderStatusEnum.CLOSED,
            ExchangeOrderStatusEnum.FILLED,
        ) and not getattr(exchange_order, "filled_reported", True):
            return False
        return covers_fill_quantity(pending.last_seen_cum_qty, exchange_order.filled)

    def _native_order_fill_source_is_implemented(self) -> bool:
        """Return whether the exchange client exposes authoritative per-fill records."""
        return (
            self.exchange_client is not None
            and getattr(self.exchange_client, "supports_native_order_fills", False) is True
        )

    @staticmethod
    def _venue_fills_match_total(
        fills: list[VenueOrderFill],
        target_total: float,
        *,
        prior_booked: float = 0.0,
        page_fill_count: int | None = None,
    ) -> bool:
        """Return whether ``prior_booked + sum(fills)`` matches ``target_total``."""
        exact_sizes = [fill.size_decimal for fill in fills if fill.size_decimal is not None]
        if not prior_booked and len(exact_sizes) == len(fills):
            exact_sum = sum((Decimal(size) for size in exact_sizes), Decimal(0))
            return math.isclose(float(exact_sum), target_total, rel_tol=1e-9, abs_tol=1e-12)
        actual = math.fsum((prior_booked, *(fill.size for fill in fills)))
        fill_count = len(fills) if page_fill_count is None else page_fill_count
        rel_tol = max(16, fill_count * 2) * sys.float_info.epsilon
        return math.isclose(actual, target_total, rel_tol=rel_tol, abs_tol=1e-12)

    @staticmethod
    def _build_venue_recovered_fill_update(
        exchange_oid: str,
        pending: PendingOrderState,
        fill: VenueOrderFill,
        cum_state: tuple[float, str | None, float | None],
    ) -> ExecutionUpdate:
        """Build one ExecutionUpdate preserving the venue fill's native IDs and fee breakdown."""
        cum_qty, cum_qty_decimal, avg_price = cum_state
        wire_type = CORE_TO_EXCHANGE_ORDER_TYPE.get(
            pending.request.order_type, ExchangeOrderTypeEnum.LIMIT
        )
        return ExecutionUpdate(
            order_id=exchange_oid,
            exec_type="trade",
            symbol=pending.request.instrument,
            side=OrderSideEnum(pending.request.side),
            order_type=wire_type,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=fill.timestamp,
            cum_qty=cum_qty,
            last_qty=fill.size,
            last_price=fill.price,
            average_price=avg_price,
            exec_id=fill.exec_id,
            trade_id=fill.trade_id,
            cl_ord_id=pending.request.client_order_id,
            liquidity_ind=fill.liquidity_ind,
            fees=list(fill.fees),
            last_qty_decimal=fill.size_decimal,
            last_price_decimal=fill.price_decimal,
            cum_qty_decimal=cum_qty_decimal,
            counter_amount_decimal=fill.counter_amount_decimal,
        )

    def _select_unmatched_venue_fills(
        self,
        exchange_oid: str,
        pending: PendingOrderState,
        venue_fills: list[VenueOrderFill],
        target_filled: float,
    ) -> list[VenueOrderFill] | None:
        """Return validated unmatched per-fill records when whole-order coverage is proven."""
        exchange_name = self._get_exchange_name()
        if not self._venue_fills_match_total(venue_fills, target_filled):
            covered_qty = math.fsum(fill.size for fill in venue_fills)
            logger.warning(
                f"[{exchange_name}] Recon: native order fills for {exchange_oid} cover "
                f"{covered_qty} vs venue total {target_filled}; deferring"
            )
            return None
        unmatched = [
            fill for fill in venue_fills if not self._has_published_exec_id(fill.exec_id, pending)
        ]
        if not self._venue_fills_match_total(
            unmatched,
            target_filled,
            prior_booked=pending.last_seen_cum_qty,
            page_fill_count=len(venue_fills),
        ):
            unmatched_qty = math.fsum(fill.size for fill in unmatched)
            logger.warning(
                f"[{exchange_name}] Recon: unmatched native fills for {exchange_oid} sum to "
                f"{unmatched_qty} vs missing gap {target_filled - pending.last_seen_cum_qty}; "
                "refusing ambiguous fill replay"
            )
            return None
        return unmatched

    async def _reconcile_native_order_fills(
        self,
        exchange_name: str,
        exchange_oid: str,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
    ) -> _GapResult | None:
        """Replay native per-fill venue records with per-asset fees before scalar fallback."""
        if not self._native_order_fill_source_is_implemented():
            return None
        venue_fills = await self._fetch_native_order_fills_safe(
            exchange_name, exchange_oid, pending.request
        )
        order_exchange = cast(OrderExchange, exchange_name)
        cid = pending.request.client_order_id
        async with pending.fill_lock:
            if self.pending_orders.get(cid) is not pending or self._gap_is_closed(
                exchange_oid, pending, exchange_order
            ):
                return "emitted"
            unmatched = (
                self._select_unmatched_venue_fills(
                    exchange_oid, pending, venue_fills, exchange_order.filled
                )
                if venue_fills is not None
                else None
            )
            if unmatched is not None:
                self._gap_fee_deferrals.pop(exchange_oid, None)
                await self._replay_unmatched_native_fills_locked(
                    exchange_oid, pending, unmatched, exchange_order.average_price
                )
                if self.pending_orders.get(cid) is not pending or self._gap_is_closed(
                    exchange_oid, pending, exchange_order
                ):
                    return "emitted"
                return "deferred"
        if not await self._confirmed_non_journaled(pending, order_exchange):
            logger.warning(
                f"[{exchange_name}] Recon: holding order {exchange_oid} "
                f"(oneshot={pending.oneshot}) until complete native fill and ledger fee "
                "evidence is visible"
            )
            return "deferred"
        return self._maybe_defer_fee_source(
            exchange_name, exchange_oid, snapshot_has_fee=False, summary_unusable=True
        )

    async def _fetch_native_order_fills_safe(
        self, exchange_name: str, exchange_oid: str, request: OrderRequestData
    ) -> list[VenueOrderFill] | None:
        """Fetch native per-fill records outside ``fill_lock``, returning None on failure."""
        client = self._require_exchange_client()
        try:
            if (
                isinstance(client, KrakenExchangeClient)
                and exchange_name == ExchangeEnum.KRAKEN
                and request.reduce_only
                and request.leverage is not None
                and request.leverage > 1
            ):
                return await client.get_native_order_fills(
                    exchange_oid, request.instrument, confirmed_margin_close=True
                )
            return await client.get_native_order_fills(exchange_oid, request.instrument)
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Recon: native order-fills lookup failed for "
                f"{exchange_oid}: {exc}"
            )
            return None

    async def _replay_unmatched_native_fills_locked(
        self,
        exchange_oid: str,
        pending: PendingOrderState,
        unmatched: list[VenueOrderFill],
        average_price: float | None,
    ) -> None:
        """Emit unmatched native fills while holding ``pending.fill_lock``, breaking on failure."""
        exchange_name = self._get_exchange_name()
        cid = pending.request.client_order_id
        running_dec: Decimal | None = (
            Decimal(str(pending.last_seen_cum_qty))
            if all(fill.size_decimal is not None for fill in unmatched)
            else None
        )
        running_float = pending.last_seen_cum_qty
        for fill in unmatched:
            if running_dec is not None and fill.size_decimal is not None:
                running_dec += Decimal(fill.size_decimal)
                cum_qty = float(running_dec)
                cum_dec: str | None = format(running_dec, "f")
            else:
                running_float += fill.size
                cum_qty = running_float
                cum_dec = None
            update = self._build_venue_recovered_fill_update(
                exchange_oid,
                pending,
                fill,
                (cum_qty, cum_dec, average_price),
            )
            try:
                await self._apply_correlated_execution(
                    update, exchange_oid, cid, pending.request, exchange_name
                )
            except Exception as exc:
                logger.error(
                    f"[{exchange_name}] Error processing native fill {fill.exec_id}: {exc}"
                )
            if not self._has_published_exec_id(fill.exec_id, pending):
                break

    async def _retry_blocked_recovery(
        self,
        pending: PendingOrderState,
        exchange_oid: str,
        exchange_order: ExchangeOrderSnapshot,
    ) -> bool:
        """Lift a fill-recovery block only on an exact proof from durable rows.

        A venue snapshot never lifts a block: a stale or zero snapshot says
        nothing about what was published. Both durable planes are read again,
        with the order row's published total, first without the fill lock
        and within :data:`_RECOVERY_PROOF_READ_TIMEOUT_S`, so a degraded
        database cannot stall live fills. Only a passing pre-check takes the
        lock, reads again, and on an exact proof replaces every watermark and
        queues unpublished rows under their own IDs. The lock is held from
        that re-check through the replay of the queue, so no live fill can
        land between them. The gap corrective then books only the
        venue-ahead remainder, once, under its stable recon ID. Anything less
        keeps the order blocked.

        Returns:
            True when the block was lifted and all queued and retained
            unresolved fills drained cleanly; False while the order stays
            blocked or any queued or unresolved fill still awaits booking.
        """
        exchange_name = self._get_exchange_name()
        if not await self._blocked_recovery_proven(pending, exchange_order, exchange_name):
            return False
        async with pending.fill_lock:
            seeds = await self._read_blocked_recovery_seeds(pending, exchange_name)
            if seeds is None or seeds.blocked_reason is not None:
                logger.error(
                    f"[{exchange_name}] Fill recovery still BLOCKED for "
                    f"{pending.request.client_order_id}: the proof failed when re-checked "
                    f"under the fill lock"
                )
                return False
            self._apply_recovery_watermarks(pending, seeds, exchange_name)
            logger.warning(
                f"[{exchange_name}] Fill recovery unblocked for {pending.request.client_order_id}: the "
                f"published prefix is now proven by exec id"
            )
            return await self._drain_pending_fills_locked(pending, exchange_oid, exchange_name)

    async def _read_blocked_recovery_seeds(
        self, pending: PendingOrderState, exchange_name: OrderExchange
    ) -> _RecoveryWatermarks | None:
        """Read both durable planes for a blocked order within the proof timeout.

        Returns:
            The seeds, or None without an order identity, on an unreadable fill
            plane, or when the read timed out.
        """
        if pending.order_public_id is None:
            return None
        try:
            async with asyncio.timeout(_RECOVERY_PROOF_READ_TIMEOUT_S):
                return await self._read_recovery_watermarks(
                    pending.request.client_order_id,
                    pending.order_public_id,
                    OrderIdentityScope(
                        exchange=exchange_name,
                        instrument=pending.request.instrument,
                        mode=pending.request.mode,
                        wallet_public_id=pending.request.wallet_public_id or self.wallet_public_id,
                        exchange_order_id=pending.exchange_order_id,
                        instrument_public_id=pending.instrument_public_id,
                        order_public_id=pending.order_public_id,
                    ),
                    pending.published_total_record,
                )
        except TimeoutError:
            logger.warning(
                f"[{exchange_name}] Fill recovery proof read for "
                f"{pending.request.client_order_id} timed out after "
                f"{_RECOVERY_PROOF_READ_TIMEOUT_S}s"
            )
            return None

    async def _blocked_recovery_proven(
        self,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
        exchange_name: OrderExchange,
    ) -> bool:
        """Pre-check the proof without the fill lock and log while the order stays blocked."""
        seeds = await self._read_blocked_recovery_seeds(pending, exchange_name)
        if seeds is not None and seeds.blocked_reason is None:
            return True
        reason = seeds.blocked_reason if seeds is not None else "durable planes unreadable"
        logger.error(
            f"[{exchange_name}] Fill recovery still BLOCKED for "
            f"{pending.request.client_order_id}: {reason}; venue filled "
            f"{exchange_order.filled}, proven {pending.last_seen_cum_qty}. Nothing is "
            f"published until the published fills are proven by exec id"
        )
        return False

    async def _replay_before_correction(
        self, pending: PendingOrderState, exchange_oid: str
    ) -> bool:
        """Retry retained unresolved frames and queued fills in order under fill_lock."""
        exchange_name = self._get_exchange_name()
        async with pending.fill_lock:
            if self.pending_orders.get(pending.request.client_order_id) is not pending:
                return True
            return await self._drain_pending_fills_locked(pending, exchange_oid, exchange_name)

    async def _precheck_fill_gap(
        self,
        exchange_name: str,
        exchange_oid: str,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
    ) -> _GapResult | None:
        """Run recovery-block, queued-fill, coverage, and native per-fill checks before pricing."""
        if pending.recovery_blocked is not None and not await self._retry_blocked_recovery(
            pending, exchange_oid, exchange_order
        ):
            return "deferred"
        drained = await self._drain_pending_fills_before_correction(
            exchange_name, exchange_oid, pending, exchange_order
        )
        if drained is not None:
            return drained
        if self._gap_is_closed(exchange_oid, pending, exchange_order):
            return "no_gap"
        if not getattr(exchange_order, "filled_reported", True):
            logger.warning(
                f"[{exchange_name}] Recon: fill gap for {exchange_oid} DEFERRED — "
                f"venue reported unproven/conflicting filled={exchange_order.filled} "
                f"(local={pending.last_seen_cum_qty}); keeping tracking for clean read-back"
            )
            return "deferred"
        return await self._reconcile_native_order_fills(
            exchange_name, exchange_oid, pending, exchange_order
        )

    async def _reconcile_fill_gap(
        self,
        exchange_name: str,
        exchange_oid: str,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
    ) -> _GapResult:
        """Emit a corrective fill if exchange shows more fills than local.

        :meth:`_corrective_price` finds out what the missing part cost.

        Known limitation — market orders without price:
            If the exchange reports a market order whose snapshot has
            ``price=None``, this method first asks the venue for the
            order's OWN fills via
            :meth:`ExchangeClientBase.get_order_fill_vwap` (venue-true
            quantity-weighted average; implemented for Kraken Futures,
            whose snapshots carry only ``limitPrice``). The VWAP is
            trusted ONLY when the returned covered quantity spans the
            order's whole filled quantity within a RELATIVE 1e-6
            tolerance (venue-side decimal rounding and float summation
            can legitimately leave a fully-covered page a few ulps
            short) — a partial fills page (older fills aged out) must
            never price the entire gap. Only when
            that also yields nothing — no usable fills lookup, partial
            coverage, or a failed lookup — does it log an ERROR
            (``"no price on market order, skipping corrective fill"``)
            and return without emitting a corrective fill.

            The CCXT snapshot builder backfills ``price`` from the
            order's executed ``average`` (the venue's VWAP) when the limit
            price is absent and the order has filled, so this skip now
            only fires when the venue reports neither a price, nor an
            executed average, nor per-order fills.

            Rationale: the executor does not subscribe to ticks and thus
            cannot approximate the fill price locally. Cross-process RPC
            against the publisher adds latency + rate-limit cost and still
            drifts relative to the true VWAP. Forcing an approximate price
            would degrade position-projection accuracy silently — so when
            even the venue's own average is missing, the skip is correct.

            Impact: the local position projection lags the exchange by the
            gap quantity. Whether the gap recovers on a later iteration
            depends on the order's lifecycle — if the order remains open
            and a later snapshot populates ``price``, the next loop will
            emit the corrective fill; if the order disappears from the
            open-orders snapshot before that, ``_reconcile_disappeared_order``
            tries again. A confirmed live cancel or expiry with a known
            gap keeps its correlation for up to seven minutes. Any gap
            still missing after that requires manual reconciliation.

            Operational guidance: the ERROR log is the observability hook.
            If the same ``(exchange, exchange_oid)`` pair appears across
            multiple iterations without clearing, or if the order has
            already reached a terminal state, reconcile the position
            manually against the exchange's fill history. Do NOT
            approximate inside Snapper — the skip is the correct behaviour.

        A blocked fill recovery defers until :meth:`_retry_blocked_recovery`
        proves the published prefix exactly. If a live fill is booked while the
        price is looked up, or is being booked right now, that price belongs to
        another quantity, so the rest waits for the next cycle.
        """
        prechecked = await self._precheck_fill_gap(
            exchange_name, exchange_oid, pending, exchange_order
        )
        if prechecked is not None:
            return prechecked
        booked = pending.last_seen_cum_qty
        gap = exchange_order.filled - booked
        snapshot_has_fee = self._snapshot_has_fee(exchange_order)
        resolution = await self._resolve_fill_summary(
            exchange_name,
            exchange_oid,
            exchange_order,
            exchange_order.price,
            snapshot_has_fee,
        )
        if self._waits_for_newer_snapshot(exchange_name, exchange_oid, exchange_order, resolution):
            return "deferred"
        fill_price = await self._corrective_price(pending, exchange_order, gap, resolution)
        if pending.last_seen_cum_qty != booked or pending.fill_lock.locked():
            closed = self._gap_is_closed(exchange_oid, pending, exchange_order)
            return "no_gap" if closed else "deferred"
        if fill_price is None:
            logger.error(
                f"[{exchange_name}] Recon: fill gap for {exchange_oid} "
                f"but no price on market order, skipping corrective fill"
            )
            return "skipped"
        fee_deferral = self._maybe_defer_fee_source(
            exchange_name, exchange_oid, snapshot_has_fee, resolution.summary_unusable
        )
        if fee_deferral is not None:
            return fee_deferral
        logger.warning(
            f"[{exchange_name}] Recon: fill gap for {exchange_oid}: "
            f"exchange={exchange_order.filled} "
            f"local={pending.last_seen_cum_qty}, "
            f"corrective delta={gap} at price~{fill_price}"
        )
        corrective = self._build_corrective_fill(
            exchange_oid,
            pending,
            exchange_order,
            gap,
            fill_price,
            resolution.summary,
        )
        await self._process_execution(corrective)
        if not self._gap_is_closed(exchange_oid, pending, exchange_order):
            logger.warning(
                f"[{exchange_name}] Recon: corrective for {exchange_oid} did not "
                f"COMMIT (publish failed or the fill was orphan-buffered) — treating "
                f"as deferred so terminal paths keep the entry for the retry"
            )
            return "deferred"
        return "emitted"

    async def _drain_pending_fills_before_correction(
        self,
        exchange_name: str,
        exchange_oid: str,
        pending: PendingOrderState,
        exchange_order: ExchangeOrderSnapshot,
    ) -> _GapResult | None:
        """Drain queued unpublished fills and retained unresolved frames before a corrective.

        Returns:
            ``"deferred"`` while queued or retained fills remain unbooked,
            ``"emitted"`` when draining already satisfied the venue snapshot or
            completed the order, or ``None`` to fall through to gap checks.
        """
        replayed = False
        if pending.unpublished_fills or self._has_unresolved_fill_frames(exchange_oid):
            if not await self._replay_before_correction(pending, exchange_oid):
                if self._has_unresolved_fill_frames(exchange_oid):
                    logger.warning(
                        f"[{exchange_name}] Recon: deferring corrective or terminal for "
                        f"{exchange_oid} — unresolved fill frames remain for this order"
                    )
                return "deferred"
            replayed = True
        if replayed and (
            self.pending_orders.get(pending.request.client_order_id) is not pending
            or self._corrective_committed(pending, exchange_order)
        ):
            self._gap_fee_deferrals.pop(exchange_oid, None)
            return "emitted"
        return None

    @staticmethod
    def _corrective_fees(
        exchange_order: ExchangeOrderSnapshot,
        summary: OrderFillSummary | None,
    ) -> tuple[float | None, str | None]:
        """Derive venue-true CUMULATIVE fee fields for a corrective fill.

        Correctives used to fabricate fee=0 permanently (their stable
        exec id makes re-emission a dedup no-op, so fidelity attaches at
        first emission or never). Two honest sources, in order — BOTH
        cumulative over the order, BOTH passed through as ``cum_fee``:

        - The snapshot's order-level running commission
          (spot / walutomat).
        - The fills-summary total (futures, per-fill fees summed over
          the order's WHOLE filled quantity — the caller refuses
          partial pages).

        The executor's dual fee watermark turns the cumulative into the
        exactly-not-yet-attributed remainder: a per-corrective pro-rata
        fraction would overlap across successive gap corrections (each
        recomputed against the then-current filled total) and a
        watermark-blind passthrough would re-charge fees that live
        per-fill frames already attributed. Neither source available →
        both None (the corrective stays fee-less, exactly as honest as
        before).

        Args:
            exchange_order: The venue order snapshot driving the gap.
            summary: Fills aggregate when fetched and coverage-complete.

        Returns:
            ``(cum_fee, cum_fee_currency)`` for the corrective.
        """
        snapshot_fee = getattr(exchange_order, "fee", None)
        snapshot_fee_currency = getattr(exchange_order, "fee_currency", None)
        if snapshot_fee and snapshot_fee_currency:
            return snapshot_fee, snapshot_fee_currency
        if summary is not None and summary.fee_total is not None and summary.fee_currency:
            return summary.fee_total, summary.fee_currency
        return None, None

    async def _sleep_with_jitter(self, delay_s: float) -> None:
        """Sleep ``delay_s`` scaled by ±``_EXEC_STREAM_JITTER_FRACTION``.

        Args:
            delay_s: Base backoff delay in seconds.
        """
        jitter = 1.0 + _EXEC_STREAM_JITTER_FRACTION * (2.0 * random.random() - 1.0)
        await asyncio.sleep(delay_s * jitter)

    async def _supervise_loop(
        self,
        task_label: str,
        attempt: Callable[[], Awaitable[None]],
        pre_respawn: Callable[[], None] | None = None,
    ) -> None:
        """Respawn a core executor loop until shutdown or escalation.

        Direct generalization of :meth:`_supervise_execution_stream` for
        the order, reconciliation, and heartbeat loops, which previously
        either swallowed every fault (hot-spinning on a poisoned socket)
        or — if they did die — orphaned their siblings via the bare
        gather. Death is termination itself: a clean return while
        ``running`` and any ``Exception`` both respawn after the shared
        capped jittered backoff; ``CancelledError`` re-raises (shutdown);
        a return after ``running`` cleared exits silently (a stop closing
        the sockets makes the loops raise — that is not a death).

        A death streak older than ``_TASK_DEATH_ESCALATION_CEILING_S``
        (without a healthy run of ``_EXEC_STREAM_HEALTHY_RUNTIME_S`` to
        clear it) raises :class:`ExecutorTaskDeadError`: in-process
        respawn has proven insufficient, so the whole service crashes out
        of ``start()`` and the launcher watchdog rebuilds a fresh
        instance.

        Args:
            task_label: Stable label for logs and the restart counter.
            attempt: One full pass of the supervised loop.
            pre_respawn: Optional hook run before every re-entry after a
                death (e.g. rebuilding the order SUB socket).
        """
        exchange_name = self._get_exchange_name()
        backoff = _EXEC_STREAM_BACKOFF_INITIAL_S
        streak_started: float | None = None
        while self.running:
            if self._task_restarts.get(task_label, 0) > 0 and pre_respawn is not None:
                pre_respawn()
            started = time.monotonic()
            should_respawn = await self._run_supervised_attempt(
                task_label, attempt, backoff, exchange_name
            )
            if not should_respawn:
                return
            streak_started, backoff = self._record_supervised_task_death(
                task_label, started, streak_started, backoff, exchange_name
            )
            await self._sleep_with_jitter(backoff)
            backoff = min(backoff * 2.0, _EXEC_STREAM_BACKOFF_CAP_S)

    async def _run_supervised_attempt(
        self,
        task_label: str,
        attempt: Callable[[], Awaitable[None]],
        backoff: float,
        exchange_name: OrderExchange,
    ) -> bool:
        """Run one supervised attempt and log why it needs respawn."""
        try:
            await attempt()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self.running:
                return False
            logger.warning(
                f"[{exchange_name}] {task_label} died ({exc!r}) - "
                f"respawn #{self._task_restarts.get(task_label, 0) + 1} "
                f"after {backoff:.0f}s backoff"
            )
            return True
        if not self.running:
            return False
        logger.warning(
            f"[{exchange_name}] {task_label} returned unexpectedly - "
            f"respawn #{self._task_restarts.get(task_label, 0) + 1} "
            f"after {backoff:.0f}s backoff"
        )
        return True

    def _record_supervised_task_death(
        self,
        task_label: str,
        started: float,
        streak_started: float | None,
        backoff: float,
        exchange_name: OrderExchange,
    ) -> tuple[float, float]:
        """Update restart streak state after a supervised attempt dies."""
        now = time.monotonic()
        self._task_last_death[task_label] = now
        if now - started >= _EXEC_STREAM_HEALTHY_RUNTIME_S:
            backoff = _EXEC_STREAM_BACKOFF_INITIAL_S
            streak_started = None
            self._task_streak_started.pop(task_label, None)
            self._task_deaths_in_streak.pop(task_label, None)
        if streak_started is None:
            streak_started = now
            self._task_streak_started[task_label] = now
            self._task_deaths_in_streak[task_label] = 1
        elif now - streak_started >= _TASK_DEATH_ESCALATION_CEILING_S:
            logger.critical(
                f"[{exchange_name}] {task_label} death streak exceeded "
                f"{_TASK_DEATH_ESCALATION_CEILING_S:.0f}s - escalating to "
                f"a full service restart"
            )
            raise ExecutorTaskDeadError(task_label)
        else:
            self._task_deaths_in_streak[task_label] = (
                self._task_deaths_in_streak.get(task_label, 0) + 1
            )
        self._task_restarts[task_label] = self._task_restarts.get(task_label, 0) + 1
        return streak_started, backoff

    async def _supervise_execution_stream(self) -> None:
        """Respawn the private execution stream until shutdown.

        Replaces the previous spawn-once model in which ANY termination of
        :meth:`_execution_handler` — SDK reconnect-budget exhaustion after
        ~2 min (futures) / ~5 min (spot) of outage, a raised error, even a
        clean generator return — left fills permanently dark while the
        process kept reporting RUNNING, until an operator restarted it.

        Death signal is termination itself: a clean return is treated
        exactly like an exception (the spot generator can still end
        cleanly via its inner receive-error break), mirroring the #144
        publisher supervisor. Backoff doubles from
        ``_EXEC_STREAM_BACKOFF_INITIAL_S`` to ``_EXEC_STREAM_BACKOFF_CAP_S``
        with ±``_EXEC_STREAM_JITTER_FRACTION`` jitter and never abandons —
        each attempt is internally bounded by the venue clients' connect
        and send timeouts, so a wedged attempt cannot stall the loop. A
        stream that survived ``_EXEC_STREAM_HEALTHY_RUNTIME_S`` resets the
        backoff so an old incident's ceiling is not inherited by the next
        blip. Every attempt after a death first runs a best-effort
        :meth:`_post_reconnect_reconcile` so the dark-window gap is healed
        BEFORE the snapshot-free resubscribe. Client rebuild and
        resubscribe happen inside the venue generator on re-entry (locked
        ensure-connected, poisoned-slot rebuild); this loop deliberately
        touches no executor maps —
        ``pending_orders``/``client_by_exchange`` survive respawns, which
        is what keeps fill correlation working across the gap.

        Terminal exits: ``running`` cleared (shutdown), ``CancelledError``
        (propagates to ``start()``'s gather), ``NotImplementedError`` (the
        venue cannot stream executions — permanent, the recon loop is the
        only fill source), or a venue client that does not exist /
        advertises no WebSocket executions support.

        ``_exec_stream_restarts`` counts respawns as an observability seam
        for the future honest-heartbeat work (P2-1).
        """
        exchange_name = self._get_exchange_name()
        backoff = _EXEC_STREAM_BACKOFF_INITIAL_S
        while self.running:
            if not self._execution_stream_is_available(exchange_name):
                return
            if self._exec_stream_restarts:
                await self._post_reconnect_reconcile()
            started = time.monotonic()
            should_respawn = await self._run_execution_stream_attempt(backoff, exchange_name)
            if not should_respawn:
                return
            backoff = self._record_execution_stream_death(started, backoff)
            await self._sleep_with_jitter(backoff)
            backoff = min(backoff * 2.0, _EXEC_STREAM_BACKOFF_CAP_S)

    def _execution_stream_is_available(self, exchange_name: OrderExchange) -> bool:
        """Return whether this venue can run the private execution stream."""
        client = self.exchange_client
        if client is None or not client.supports_websocket_executions:
            logger.warning(
                f"[{exchange_name}] Execution stream unavailable on this venue - supervisor exiting"
            )
            return False
        return True

    async def _run_execution_stream_attempt(
        self,
        backoff: float,
        exchange_name: OrderExchange,
    ) -> bool:
        """Run one execution-stream attempt and log its respawn reason."""
        try:
            await self._execution_handler()
        except asyncio.CancelledError:
            raise
        except NotImplementedError:
            logger.info(
                f"[{exchange_name}] Exchange client does not support execution "
                f"streaming - supervisor exiting"
            )
            return False
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Execution stream died ({exc!r}) - "
                f"respawn #{self._exec_stream_restarts + 1} after {backoff:.0f}s backoff"
            )
            return True
        if not self.running:
            return False
        logger.warning(
            f"[{exchange_name}] Execution stream returned cleanly - "
            f"respawn #{self._exec_stream_restarts + 1} after {backoff:.0f}s backoff"
        )
        return True

    def _record_execution_stream_death(self, started: float, backoff: float) -> float:
        """Update execution-stream restart streak state and return next sleep base."""
        self._exec_stream_restarts += 1
        now = time.monotonic()
        self._task_last_death["execution_stream"] = now
        if now - started >= _EXEC_STREAM_HEALTHY_RUNTIME_S:
            backoff = _EXEC_STREAM_BACKOFF_INITIAL_S
            self._task_streak_started.pop("execution_stream", None)
            self._task_deaths_in_streak.pop("execution_stream", None)
        if "execution_stream" not in self._task_streak_started:
            self._task_streak_started["execution_stream"] = now
            self._task_deaths_in_streak["execution_stream"] = 1
        else:
            self._task_deaths_in_streak["execution_stream"] = (
                self._task_deaths_in_streak.get("execution_stream", 0) + 1
            )
        return backoff

    async def _execution_handler(self) -> None:
        """Consume one execution-stream pass from the exchange WebSocket.

        Single pass by design: any termination — clean generator end or a
        raised error — returns or propagates to
        :meth:`_supervise_execution_stream`, which owns logging, backoff,
        and respawn (the broad swallow that used to live here hid death
        from any caller). The ``finally`` aclose runs the generator's
        finalizers (venue-side unsubscribe, poisoned-slot
        compare-and-clear) deterministically BEFORE the supervisor's next
        attempt, so a stale generator's deferred cleanup can never
        unsubscribe the fills feed out from under a freshly subscribed
        stream. The contract type is ``AsyncIterator`` (not every test
        double is a generator), hence the runtime ``AsyncGenerator``
        check instead of ``contextlib.aclosing``.
        """
        if self.exchange_client is None:
            logger.warning(f"ExchangeExecutorService: {_EXCHANGE_NOT_INIT_MSG}")
            return
        if not self.exchange_client.supports_websocket_executions:
            logger.warning(
                "ExchangeExecutorService: WebSocket executions unsupported; skipping handler"
            )
            return
        exchange_name = self._get_exchange_name()
        with egress_identity(
            exchange=exchange_name,
            traffic_class="private",
            owner="executor",
            operation="order_ws",
        ):
            stream = self.exchange_client.subscribe_executions()
            try:
                async for message in stream:
                    if not self.running:
                        break
                    await self._process_execution(message)
            finally:
                if isinstance(stream, AsyncGenerator):
                    await stream.aclose()

    def _cleanup_expired_orphans(self) -> None:
        """Remove orphaned executions that exceeded TTL.

        Each buffered frame expires on its own arrival time, so a fresh
        frame for an order outlives an older one; every dropped frame is
        counted in ``orphan_drop_count``. While a submit has no venue
        order id yet, the longer ``_ORPHAN_UNANSWERED_SUBMIT_TTL_S``
        applies, because the frames may belong to that order. Once a
        tracked order has the id, its frames don't expire: they are booked
        as soon as its row and its acceptance are written, and the
        heartbeat must not drop them in between. The owners of a live
        wallet are told about a dropped fill that is not booked.

        Called from two sites:

        - The heartbeat, every second — handles steady-state cases
          where no new orphans arrive to trigger lazy eviction.
        - The inline insert path in :meth:`_resolve_execution_order` —
          drops stale entries BEFORE adding a new one so the dict
          stays bounded by the TTL window even when the heartbeat
          hangs. Without this lazy eviction a sustained stream of
          unmapped executions would let ``orphaned_executions`` grow
          unbounded.
        """
        now = time.monotonic()
        tracked = {entry.exchange_order_id for entry in self.pending_orders.values()}
        ttl_s = self.orphan_ttl_seconds if all(tracked) else _ORPHAN_UNANSWERED_SUBMIT_TTL_S
        dropped = 0
        for key in self.orphaned_executions.keys() - tracked:
            frames = self.orphaned_executions[key]
            fresh = [entry for entry in frames if now - entry[1] <= ttl_s]
            dropped += len(frames) - len(fresh)
            self._schedule_unmatched_fill_page(
                key, [frame for frame, arrived in frames if now - arrived > ttl_s]
            )
            if fresh:
                self.orphaned_executions[key] = fresh
            else:
                del self.orphaned_executions[key]
        self.orphan_drop_count += dropped
        if dropped:
            exchange_name = self._get_exchange_name()
            logger.info(
                f"[{exchange_name}] Dropped {dropped} orphaned executions after TTL "
                f"(total drops: {self.orphan_drop_count})"
            )

    def _schedule_unmatched_fill_page(
        self, exchange_order_id: str, expired: list[ExecutionUpdate]
    ) -> None:
        """Queue a page when a live wallet drops a fill, without waiting for it.

        Only a trade frame with a quantity is a fill. A status frame, or a
        trade frame that only ends an order, reports nothing new. A later
        fill joins the notice of its order while that one is still repeated.

        Args:
            exchange_order_id: Exchange-assigned order ID of the frames.
            expired: Frames that found no order in time.
        """
        if self.msg_publisher is None or self._account_mode() == "paper":
            return
        fills = [
            frame
            for frame in expired
            if frame.exec_type == "trade" and is_positive_finite(frame.last_qty)
        ]
        if not fills:
            return
        if exchange_order_id in self._unmatched_fills:
            self._unmatched_fills[exchange_order_id].extend(fills)
            return
        self._unmatched_fills[exchange_order_id] = fills
        task = asyncio.create_task(
            self._publish_unmatched_fill_page(self.msg_publisher, exchange_order_id, fills)
        )
        self._portfolio_drift_notification_tasks.add(task)
        task.add_done_callback(self._portfolio_drift_notification_tasks.discard)

    async def _publish_unmatched_fill_page(
        self,
        publisher: MessagePublisher,
        exchange_order_id: str,
        fills: list[ExecutionUpdate],
    ) -> None:
        """Repeat the notice until the fills are booked, keeping every error out of execution.

        Args:
            publisher: Sender of this run of the executor.
            exchange_order_id: Exchange-assigned order ID of the fills.
            fills: Dropped fills of this order. Later ones join this list.
        """
        try:
            for pause_s in _UNMATCHED_FILL_NOTICE_PAUSES_S:
                await asyncio.sleep(pause_s)
                try:
                    page = await self._build_unmatched_fill_page(
                        publisher.tracker, exchange_order_id, fills
                    )
                    if page is None:
                        return
                    await publisher.send(UNMATCHED_FILL_TOPIC, page, flags=zmq.NOBLOCK)
                except Exception as exc:
                    logger.warning(
                        f"[{self._get_exchange_name()}] Could not publish the alert about the "
                        f"dropped fill of {exchange_order_id}: {exc!r}"
                    )
        finally:
            self._unmatched_fills.pop(exchange_order_id, None)

    async def _build_unmatched_fill_page(
        self, tracker: SequenceTracker, exchange_order_id: str, fills: list[ExecutionUpdate]
    ) -> UnmatchedFillPage | None:
        """Describe the dropped fills of one order that are not booked.

        Reconciliation books a missing quantity under an ID of its own that names
        the order. The venue's own report can still follow, so such an order
        counts as booked. If nobody can look, every fill counts as unbooked: an
        alert too many is better than a wrong position that nobody knows about. A fill
        without an execution ID can't be looked for, so the notice says that nobody
        could check.

        Args:
            tracker: Source of the message's session and sequence.
            exchange_order_id: Exchange-assigned order ID of the fills.
            fills: Dropped fills of this order.

        Returns:
            The notice, or None if every fill is booked by now.
        """
        pair = next((fill.symbol for fill in fills if fill.symbol), None)
        booked = None if pair is None else await self._read_booked_fill_ids(exchange_order_id, pair)
        ids = booked or set()
        if any(exec_id.startswith(f"recon-{exchange_order_id}-") for exec_id in ids):
            return None
        unbooked = {
            fill.exec_id or position: fill
            for position, fill in enumerate(fills)
            if fill.exec_id not in ids
        }
        if not unbooked:
            return None
        quantity = sum((Decimal(str(fill.last_qty)) for fill in unbooked.values()), Decimal())
        return UnmatchedFillPage(
            sequence_id=tracker.next_sequence(UNMATCHED_FILL_TOPIC),
            public_id=str(uuid7()),
            timestamp=datetime.now(UTC),
            session_id=tracker.session_id,
            wallet_public_id=self.wallet_public_id,
            exchange=self._get_exchange_name(),
            exchange_order_id=exchange_order_id,
            instrument=pair,
            side=TradeSideEnum(fills[0].side.value),
            quantity=f"{quantity:f}",
            is_checked=booked is not None and all(fill.exec_id for fill in unbooked.values()),
        )

    async def _read_booked_fill_ids(self, exchange_order_id: str, pair: str) -> set[str] | None:
        """Read the IDs of the booked fills of a market, for one dropped order at a time.

        Many unknown orders at once must not take the connections that the
        booking of other fills needs.

        Args:
            exchange_order_id: Order to name in the log.
            pair: Market of its fills.

        Returns:
            The IDs, or None if the read failed.
        """
        shard_key = compute_shard_key(
            instrument=pair,
            exchange=self._get_exchange_name(),
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=self.wallet_public_id,
            strategy_tag=None,
        )
        try:
            repository = self._require_sqlalchemy_repository()
            async with (
                self._unmatched_fill_read_lock,
                asyncio.timeout(_UNMATCHED_FILL_READ_TIMEOUT_S),
            ):
                return await repository.get_fill_exec_ids_for_shard(shard_key)
        except Exception as exc:
            logger.warning(
                f"[{self._get_exchange_name()}] Could not check whether the dropped fill of "
                f"{exchange_order_id} is booked, alerting anyway: {exc!r}"
            )
            return None

    async def _flush_orphaned_inline(self, exchange_order_id: str) -> None:
        """Process a buffered orphan execution synchronously, in caller order.

        The terminal-verified ambiguous path awaits the
        buffered WS fill BEFORE REST reconciliation: the fill keeps its
        full fidelity (exec id, fees, exact prices) and advances
        ``last_seen_cum_qty``, so the reconciler then emits only the
        remaining gap — no interleaving with the synthetic terminal is
        possible, unlike the background-task flush used on the normal
        acceptance path.

        Args:
            exchange_order_id: Exchange-assigned order ID to flush.
        """
        orphans = self.orphaned_executions.pop(exchange_order_id, None)
        if orphans:
            exchange_name = self._get_exchange_name()
            logger.info(
                f"[{exchange_name}] Processing buffered orphan execution inline "
                f"for {exchange_order_id} before REST reconciliation ({len(orphans)} frames)"
            )
            await self._drain_orphans(exchange_order_id, orphans)

    def _try_process_orphaned(self, exchange_order_id: str, client_order_id: str) -> None:
        """Try to process any orphaned execution for a newly mapped order.

        Called after ACK when client_by_exchange mapping is established.
        The order's whole buffered list moves to one background task, so
        only one drain can ever own it.

        Args:
            exchange_order_id: Exchange-assigned order ID.
            client_order_id: Client-assigned order ID.
        """
        orphans = self.orphaned_executions.pop(exchange_order_id, None)
        if orphans:
            exchange_name = self._get_exchange_name()
            logger.info(
                f"[{exchange_name}] Processing buffered orphan execution for {exchange_order_id} "
                f"({len(orphans)} frames)"
            )
            task = asyncio.create_task(self._drain_orphans(exchange_order_id, orphans))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

    async def _drain_orphans(
        self, exchange_order_id: str, orphans: list[tuple[ExecutionUpdate, float]]
    ) -> None:
        """Book an order's buffered executions in arrival order, as one section.

        The frames run one after another under the order's ``fill_lock``,
        held across the whole list, so a live frame that arrives during
        the drain waits until every buffered frame is booked. Each frame's
        delta is then taken against the committed cumulative that the
        frame before it left, and a frame whose cumulative is not above it
        books nothing, as on the live path. If the order is no longer
        tracked, each frame takes the normal path, which buffers or drops
        it again.

        Args:
            exchange_order_id: Exchange-assigned order ID the frames belong to.
            orphans: The order's buffered frames, oldest first.
        """
        exchange_name = self._get_exchange_name()
        client_order_id = self.client_by_exchange.get(exchange_order_id)
        holder = self.pending_orders.get(client_order_id) if client_order_id is not None else None
        if holder is None:
            for execution, _ in orphans:
                await self._process_execution(execution)
            return
        async with holder.fill_lock:
            await self._book_orphans(orphans, holder, exchange_name)

    async def _book_orphans(
        self,
        orphans: list[tuple[ExecutionUpdate, float]],
        holder: PendingOrderState,
        exchange_name: OrderExchange,
    ) -> None:
        """Book buffered frames in arrival order while the caller holds ``holder.fill_lock``."""
        for execution, _ in orphans:
            await self._apply_buffered_execution(execution, holder, exchange_name)

    async def _apply_buffered_execution(
        self,
        execution: ExecutionUpdate,
        holder: PendingOrderState,
        exchange_name: OrderExchange,
    ) -> None:
        """Apply one buffered frame while the drain holds ``holder.fill_lock``.

        A frame that no longer correlates to ``holder`` is not booked under
        this lock. If an earlier frame in the same drain ended the order,
        the frame goes back to the orphan buffer. If it now maps to another
        tracked entry, a warning names it, so a fill left to reconciliation
        leaves a trace. A failure is logged and the drain moves on to the
        next frame, as :meth:`_process_execution` does for a single frame.

        Args:
            execution: One buffered execution frame.
            holder: The tracked entry whose ``fill_lock`` the drain holds.
            exchange_name: Exchange name for logs.
        """
        try:
            resolved = self._resolve_execution_order(execution, exchange_name)
            if resolved is None:
                return
            exchange_order_id, client_order_id, original_order = resolved
            if self.pending_orders.get(client_order_id) is not holder:
                logger.warning(
                    f"[{exchange_name}] Buffered execution {execution.exec_id} for "
                    f"{exchange_order_id} now correlates to {client_order_id}, not the order "
                    f"being drained; not booked under the drain's lock, so reconciliation "
                    f"must recover it"
                )
                return
            await self._apply_correlated_execution(
                execution, exchange_order_id, client_order_id, original_order, exchange_name
            )
        except Exception as e:
            logger.error(f"[{exchange_name}] Error processing buffered execution: {e}")

    def _buffer_orphan(
        self, exchange_order_id: str, execution: ExecutionUpdate, exchange_name: OrderExchange
    ) -> None:
        """Append one not-yet-correlated frame to its order's orphan list.

        Frames keep their arrival order, and each carries its own arrival
        time for the TTL. The first frame of an order is logged. Past
        ``orphan_max_frames_per_order`` the oldest frame is dropped,
        counted and logged, so one order cannot grow the buffer without
        bound inside the TTL window.

        Args:
            exchange_order_id: Exchange-assigned order ID of the frame.
            execution: The frame that arrived before the order's ack.
            exchange_name: Exchange name for logs.
        """
        self._cleanup_expired_orphans()
        frames = self.orphaned_executions.get(exchange_order_id)
        if frames is None:
            frames = []
            self.orphaned_executions[exchange_order_id] = frames
            logger.info(
                f"[{exchange_name}] Buffered orphan execution for {exchange_order_id} "
                f"(status={execution.exec_type}, awaiting ACK or TTL expiry)"
            )
        elif len(frames) >= self.orphan_max_frames_per_order:
            frames.pop(0)
            self.orphan_drop_count += 1
            logger.warning(
                f"[{exchange_name}] Orphan buffer for {exchange_order_id} reached "
                f"{self.orphan_max_frames_per_order} frames; dropped the oldest "
                f"(total drops: {self.orphan_drop_count})"
            )
        frames.append((execution, time.monotonic()))

    def _resolve_execution_order(
        self, execution: ExecutionUpdate, exchange_name: OrderExchange
    ) -> tuple[str, str, OrderRequestData] | None:
        """Resolve execution to its order using two-level correlation.

        Args:
            execution: Execution update from exchange.
            exchange_name: Exchange name for logging.

        Returns:
            Tuple of (exchange_order_id, client_order_id, original_order)
            or None if correlation fails or execution should be skipped.
        """
        exchange_order_id = execution.order_id
        if exchange_order_id is None:
            logger.warning(
                f"[{exchange_name}] Received execution with None order_id, cannot correlate"
            )
            return None
        client_order_id = self.client_by_exchange.get(exchange_order_id)
        if client_order_id is None:
            self._buffer_orphan(exchange_order_id, execution, exchange_name)
            return None
        pending = self.pending_orders.get(client_order_id)
        if pending is None:
            logger.warning(
                f"[{exchange_name}] Received execution for unknown client order: "
                f"{client_order_id} (exchange: {exchange_order_id})"
            )
            return None
        return exchange_order_id, client_order_id, pending.request

    @staticmethod
    def _resolved_terminal_cum_fill(
        exchange_name: OrderExchange,
        execution: ExecutionUpdate,
        pending: PendingOrderState | None,
    ) -> float | None:
        """Return the highest venue-proven final fill from a stream or held cancel.

        Uses ``execution.cum_qty`` on Kraken Spot and Kraken Futures terminals
        and preserves any prior venue-proven REST cancel total retained on
        ``pending.cancel_proven_filled`` when reconciliation finishes a held
        cancel via a synthetic terminal. Returns ``None`` when neither source
        proved a final total.
        """
        stream_cum = (
            execution.cum_qty
            if exchange_name in (ExchangeEnum.KRAKEN, ExchangeEnum.KRAKEN_FUTURES)
            and execution.cum_qty is not None
            else None
        )
        held_cum = pending.cancel_proven_filled if pending is not None else None
        if stream_cum is None:
            return held_cum
        if held_cum is None:
            return stream_cum
        return max(stream_cum, held_cum)

    async def _handle_cancellation(
        self,
        execution: ExecutionUpdate,
        exchange_order_id: str,
        client_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Handle cancelled or expired execution, writing durable evidence first.

        Records the durable ``order_terminal`` venue event FIRST (with its
        metadata lookup) before updating the local ``Order`` row, publishing
        the stream-terminal bus event (:meth:`_publish_stream_terminal_event`)
        and releasing correlation once reported fills and row projection
        catch up. The live venue stream and reconciliation's
        disappeared-order path both converge here.

        On an ``Exception`` during metadata lookup or the record-once write, or
        when a SQL repository cannot build ``order_terminal`` because required
        identifiers are missing or empty (for example an empty or ``None``
        instrument), the terminal is held in ``_unrecorded_order_terminals``
        via :meth:`_hold_unrecorded_order_terminal` (without ``strategy_tag``
        so the retry re-resolves it from the durable command, or emits the
        G3-C WARN drop metric if it stays unresolvable), and this method returns
        ``True`` WITHOUT updating the ``Order`` row, publishing the stream
        terminal, or popping ``pending_orders`` / ``client_by_exchange``.
        Skipping those downstream steps while held guarantees an ``Order``
        row never becomes ``CANCELED`` or ``EXPIRED`` without durable
        ``order_terminal`` evidence, even across a process restart or retry-map
        eviction: the next reconciliation cycle drains the retry map and
        re-detects the still-tracked disappeared order, or startup recovery
        picks up the still-active ``Order`` row and re-runs this handler
        idempotently via ``insert_order_terminal_once``. When the terminal row
        already existed on a SQL repository (``insert_order_terminal_once``
        returning ``False`` with complete identifiers) or on a non-SQL
        repository, downstream steps proceed normally. ``asyncio.CancelledError``
        propagates and is not held.

        Queued unpublished fills publish first. While one stays queued, or
        fill recovery is blocked, the terminal is held the same way and
        reconciliation replays the fills before it. The frame's filled
        cumulative raises ``cancel_reported_filled``; while that exceeds the
        booked quantity the terminal is held too, whether the frame came from
        the stream or from reconciliation's synthetic terminal after a stale
        read. The ``order_terminal`` row records the venue-proven cumulative
        when a Kraken stream terminal states ``cum_qty``, leaving it ``None``
        otherwise.

        Once evidence is recorded, attempt the ``Order`` row update before
        publishing the stream terminal. Publish even if the row update
        fails so the engine can release its in-flight guard. Keep tracking
        until the row update succeeds. Re-entry finds the existing evidence
        idempotently and skips a stream publish already sent for this holder.
        The lifecycle fold and G2 cancel retirement read the durable event
        independently of the order-row projection.

        Args:
            execution: Execution update.
            exchange_order_id: Exchange-assigned order ID.
            client_order_id: Client-assigned order ID.
            exchange_name: Exchange name for logging.

        Returns:
            True if the execution was a cancellation and was handled or held.
        """
        if execution.exec_type not in ("canceled", "expired"):
            return False
        pending = self.pending_orders.get(client_order_id)
        if pending is not None and not await self._prepare_stream_cancellation(
            execution, pending, exchange_order_id, exchange_name
        ):
            return True
        fallback_instrument = getattr(execution, "symbol", "") or ""
        if not fallback_instrument and pending is not None:
            fallback_instrument = pending.request.instrument or ""
        if pending is not None:
            execution = pending.remember_terminal(
                execution, private_stream=self.PRIVATE_TERMINAL_STREAM
            )
        proven_cum = self._resolved_terminal_cum_fill(exchange_name, execution, pending)
        params = self._order_terminal_params(
            _OrderTerminalSpec(
                exchange_name=exchange_name,
                instrument=fallback_instrument,
                exchange_order_id=exchange_order_id,
                client_order_id=client_order_id,
                status="expired" if execution.exec_type == "expired" else "canceled",
                proven_cum=proven_cum,
            )
        )
        instrument = await self._record_or_hold_order_terminal(
            client_order_id, params, pending, exchange_name
        )
        if instrument is None:
            return True
        status = (
            ExchangeOrderStatusEnum.CANCELED
            if execution.exec_type == "canceled"
            else ExchangeOrderStatusEnum.EXPIRED
        )
        projected = await self._project_terminal_order_row(
            pending, status, exchange_order_id, exchange_name
        )
        if (
            pending is None
            or not pending.terminal_published
            or not covers_fill_quantity(pending.terminal_filled_quantity, proven_cum or 0.0)
        ):
            published = await self._publish_stream_terminal_event(params, instrument, pending)
            if pending is not None:
                pending.terminal_published = published
                pending.terminal_filled_quantity = proven_cum or 0.0
        if not projected:
            return True
        self._forget_pending_order(client_order_id)
        self.client_by_exchange.pop(exchange_order_id, None)
        logger.info(
            f"[{exchange_name}] Order {client_order_id} {execution.exec_type}, cleaned up maps"
        )
        return True

    async def _prepare_stream_cancellation(
        self,
        execution: ExecutionUpdate,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Drain queued fills and hold stream cancel while fills remain unbooked.

        Returns:
            True when stream terminalization may continue for this holder.
        """
        stream_proven = (
            float(execution.cum_qty)
            if exchange_name in (ExchangeEnum.KRAKEN, ExchangeEnum.KRAKEN_FUTURES)
            and execution.cum_qty is not None
            else None
        )
        self._update_cancel_fill_floor(
            pending,
            reported_filled=float(execution.cum_qty or 0.0),
            proven_filled=stream_proven,
        )
        if not await self._drain_unpublished_fills(
            pending, exchange_order_id, exchange_name
        ) or self._cancel_fill_unbooked(pending, exchange_name):
            pending.remember_terminal(execution, private_stream=self.PRIVATE_TERMINAL_STREAM)
            return False
        return self.pending_orders.get(pending.request.client_order_id) is pending

    async def _drain_unpublished_fills(
        self,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Publish queued fills in order before a terminal can end tracking.

        The caller holds the order's fill lock. A blocked fill recovery never
        drains: its queue cannot be proven unpublished.

        Returns:
            True when no fill awaits publication; False holds the terminal.
        """
        if pending.recovery_blocked is None and await self._drain_pending_fills_locked(
            pending, exchange_order_id, exchange_name
        ):
            return True
        unresolved = len(self._unresolved_fill_frames.get(exchange_order_id, ()))
        logger.warning(
            f"[{exchange_name}] Terminal for {pending.request.client_order_id} HELD: "
            f"{len(pending.unpublished_fills)} recorded fills await publication, "
            f"{unresolved} unresolved fill frames remain "
            f"(recovery blocked: {pending.recovery_blocked}); reconciliation replays "
            f"them before the terminal"
        )
        return False

    async def _drain_pending_fills_locked(
        self,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Drain retained unresolved frames before any trailing queued fills under fill_lock.

        Retained frames drain first so a queued fill recorded after a retained
        frame cannot overtake it; any earlier queued prefix needed by a retained
        head still drains in order inside
        :meth:`_drain_unresolved_fill_frames_locked`. If draining retained frames
        moved a newly failed publish into ``pending.unpublished_fills``, stop
        immediately instead of retrying that same publish in the same pass.

        Returns:
            True when both retained frames and queued unpublished fills are empty.
        """
        initial_queued = frozenset(pending.unpublished_fills)
        if self._has_unresolved_fill_frames(
            exchange_order_id
        ) and not await self._drain_unresolved_fill_frames_locked(
            pending, exchange_order_id, exchange_name
        ):
            return False
        if pending.unpublished_fills:
            if not initial_queued.issuperset(pending.unpublished_fills):
                return False
            return await self._publish_queued_fills(pending, exchange_order_id)
        return True

    async def _publish_queued_fills(
        self,
        pending: PendingOrderState,
        exchange_order_id: str,
        *,
        stop_after_exec_id: str | None = None,
    ) -> bool:
        """Publish queued fills in order under the caller's fill lock.

        When ``stop_after_exec_id`` is set, stop as soon as that exact entry
        leaves ``pending.unpublished_fills`` so later queued fills cannot
        overtake retained unresolved frames behind it.

        Returns:
            True when the requested prefix or full queue drained, or tracking
            ended; False when a publish still fails.
        """
        client_order_id = pending.request.client_order_id
        exchange_name = self._get_exchange_name()
        while pending.unpublished_fills:
            exec_id, entry = next(iter(pending.unpublished_fills.items()))
            retry = self._unpublished_fill_update(
                entry, exchange_order_id, pending.request, exchange_name
            )
            await self._book_single_fill(retry, exchange_order_id, pending.request, exchange_name)
            if self.pending_orders.get(client_order_id) is not pending:
                return True
            if exec_id in pending.unpublished_fills:
                return False
            if stop_after_exec_id is not None and exec_id == stop_after_exec_id:
                return True
        return True

    async def _handle_lifecycle_ack(
        self,
        execution: ExecutionUpdate,
        client_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Project a resting-order acknowledgement as OPEN without booking a fill.

        A venue ``new``/``pending_new``/``status`` frame for a freshly placed
        RESTING order carries no traded quantity and a non-terminal normalized
        status. Booking it as a fill (the pre-fix behaviour) projected the order
        row terminal-CLOSED with zero filled, dropped the still-live order from
        tracking so real later fills orphaned, and — worse — published a
        zero-delta EXECUTED carrying a lifecycle-terminal ``FILLED`` status that
        releases the engine's in-flight guard, retires the command, and lets a
        duplicate order through while the original still rests reserving funds.
        Intercepting here advances the order row ``pending`` to ``OPEN`` exactly
        once (idempotent via ``open_row_projected``), keeps the order tracked
        even when its row insert failed (``db_order_id is None``), and publishes
        NOTHING — the order genuinely rests and nothing has filled.

        Args:
            execution: Execution update from the exchange stream.
            client_order_id: Client-assigned order ID.
            exchange_name: Exchange name for logging.

        Returns:
            True when the frame was a lifecycle acknowledgement handled here;
            False when it must fall through to fill booking.
        """
        if not is_lifecycle_only(execution):
            return False
        pending = self.pending_orders.get(client_order_id)
        if pending is None:
            return True
        if (
            self.exchange_client is not None
            and pending.db_order_id is not None
            and not pending.open_row_projected
        ):
            new_db_order_id = await self.exchange_client._log_order_update_to_db(
                db_order_id=pending.db_order_id,
                status=ExchangeOrderStatusEnum.OPEN,
            )
            if new_db_order_id is not None:
                pending.db_order_id = new_db_order_id
            pending.open_row_projected = True
            logger.info(
                f"[{exchange_name}] Order {client_order_id} acknowledged resting on venue "
                f"(exec_type={execution.exec_type}); projected OPEN"
            )
        return True

    @staticmethod
    def _resolve_fill_quantities(
        execution: ExecutionUpdate,
        prev_cum: float,
        *,
        tracked: bool = False,
        exact: bool = False,
    ) -> tuple[float, float, float, float]:
        """Derive cumulative and delta quantities from an execution update.

        For a TRACKED order whose frame carries both the absolute
        cumulative and a venue delta, the published delta is anchored to
        the COMMITTED cumulative (``cum_qty - prev_cum``) rather than the
        venue's ``last_qty``: the engine applies deltas, so every
        published delta must close the distance from what was actually
        published before. After any pending Kraken retries, the next
        cum-carrying frame absorbs the remaining gap instead of
        leaving the engine permanently behind venue truth (a divergence
        the recon loop cannot see, because the executor-side cumulative
        matches the venue). The two values coincide in normal operation;
        a divergence is logged. Untracked orders keep the venue delta —
        with no committed cumulative to anchor to, cum-diff deltas would
        repeat-count across frames.

        Status-only frames (neither ``cum_qty`` nor ``last_qty``, e.g.
        synthetic terminals) resolve to the COMMITTED cumulative with a
        zero delta: resolving them to 0.0 turned every terminal for a
        partially-filled order into a NEGATIVE delta that a
        delta-applying engine would book as a position reversal.

        Args:
            execution: Execution update from exchange.
            prev_cum: Previously seen cumulative quantity for this order.
            tracked: True when the order has a pending entry whose
                committed cumulative advances on successful publish.
            exact: Use decimal deltas for a possible one-shot journal or a proven Spot fill.

        Returns:
            Tuple of (cum_qty, delta_size, delta_price, avg_price).
        """
        if execution.cum_qty is not None:
            cum_qty = execution.cum_qty
        elif execution.last_qty is not None:
            cum_qty = prev_cum + execution.last_qty
        else:
            cum_qty = prev_cum
        if (
            tracked
            and execution.cum_qty is not None
            and execution.last_qty is not None
            and execution.last_price is not None
        ):
            delta_size = _fill_delta(cum_qty, prev_cum, exact)
            delta_price = execution.last_price
            if abs(delta_size - execution.last_qty) > max(1e-12, abs(execution.last_qty) * 1e-6):
                logger.warning(
                    f"Cum-anchored delta {delta_size} diverges from venue last_qty "
                    f"{execution.last_qty} (cum {cum_qty}, committed {prev_cum}) - "
                    f"absorbing unpublished gap"
                )
        elif execution.last_qty is not None and execution.last_price is not None:
            delta_size = execution.last_qty
            delta_price = execution.last_price
        else:
            delta_size = _fill_delta(cum_qty, prev_cum, exact)
            delta_price = execution.average_price or 0.0
        avg_price = execution.average_price or delta_price
        return cum_qty, delta_size, delta_price, avg_price

    @staticmethod
    def _determine_fill_status(
        execution: ExecutionUpdate,
        cum_qty: float,
        expected_qty: float,
    ) -> FillStatus:
        """Determine whether execution represents a full or partial fill.

        Args:
            execution: Execution update from exchange.
            cum_qty: Resolved cumulative filled quantity.
            expected_qty: Absolute expected order quantity.

        Returns:
            Fill status literal.
        """
        if execution.cum_qty is None and execution.last_qty is None:
            return to_fill_status(execution)
        tolerance = max(1e-12, expected_qty * 1e-6)
        qty_complete = cum_qty >= expected_qty - tolerance
        exchange_terminal = execution.cum_qty is not None and execution.order_status in (
            ExchangeOrderStatusEnum.CLOSED,
            ExchangeOrderStatusEnum.CANCELED,
        )
        return (
            FillStatusEnum.FILLED if qty_complete or exchange_terminal else FillStatusEnum.PARTIAL
        )

    @staticmethod
    def _fill_terminalizes_order(
        fill: ExecutionData,
        execution: ExecutionUpdate,
        persisted_cum: float,
        expected_qty: float,
    ) -> bool:
        """Return whether a fill affirmatively closes the order row.

        A ``FILLED`` fill-status verdict alone is insufficient to project the
        order row terminal: the venue must evidence terminality — the persisted
        cumulative reached the order quantity, or the venue's normalized status
        is terminal (closed/canceled/expired). This stops a quantity-less
        acknowledgement that :func:`to_fill_status` defaults to ``FILLED`` from
        closing a still-resting order.

        Args:
            fill: The projected fill event.
            execution: The originating execution update.
            persisted_cum: Durable cumulative filled quantity after this fill.
            expected_qty: Absolute expected order quantity.

        Returns:
            Whether the order row should be projected CLOSED.
        """
        if fill.status != FillStatusEnum.FILLED:
            return False
        tolerance = max(1e-12, abs(expected_qty) * 1e-6)
        quantity_complete = persisted_cum > 0 and persisted_cum >= abs(expected_qty) - tolerance
        return quantity_complete or order_status_is_terminal(execution.order_status)

    @staticmethod
    def _resolve_fee(
        execution: ExecutionUpdate, *, quote_asset: str | None = None
    ) -> tuple[float, str]:
        """Resolve scalar fee amount and asset from execution data.

        Priority: a single finite fee in ``quote_asset`` when one is given, then
        fee_usd_equiv (USD, incl. negative rebates), then non-zero entries
        from fees breakdown (native currency). Only exact zeros can be
        ignored when deciding whether the quote fee covers the whole charge.
        Apply the 1e-12 cutoff before recording a stream fee. Retries reuse
        that result without applying a second cutoff to cumulative deltas.

        Args:
            execution: Execution update with optional fee fields.
            quote_asset: Book a lone fee charged in this asset as it is, so
                the fill uses the currency of the venue's cumulative fee.

        Returns:
            Tuple of (fee_amount, fee_asset). Zero fee returns (0.0, "").
        """
        if quote_asset:
            match [entry for entry in execution.fees or [] if entry.quantity != 0]:
                case [fee] if (
                    fee.asset == quote_asset
                    and math.isfinite(fee.quantity)
                    and abs(fee.quantity) > 1e-12
                ):
                    return fee.quantity, quote_asset
        if execution.fee_usd_equiv is not None and abs(execution.fee_usd_equiv) > 1e-12:
            return execution.fee_usd_equiv, "USD"
        nonzero = [entry for entry in execution.fees or [] if abs(entry.quantity) > 1e-12]
        first = next(iter(nonzero), None)
        if first is None:
            return 0.0, ""
        if len(nonzero) > 1:
            logger.warning(
                "Multi-asset fees not supported, using first entry: {}",
                execution.fees,
            )
        return first.quantity, first.asset

    def _execution_fee(
        self,
        execution: ExecutionUpdate,
        pending: PendingOrderState | None,
        exchange_name: OrderExchange,
    ) -> tuple[float, str]:
        """Prefer the recorded delta even when a retry carries a revised cumulative fee."""
        if isinstance(execution, _RecoveredFillUpdate):
            return execution.recorded_fee
        if (
            pending is not None
            and execution.exec_id
            and execution.exec_id in pending.unpublished_fees
        ):
            return pending.unpublished_fees[execution.exec_id]
        cum_fee = getattr(execution, "cum_fee", None)
        if cum_fee is not None:
            asset = getattr(execution, "cum_fee_currency", None) or ""
            anchor = pending.last_published_fee.get(asset, 0.0) if pending is not None else 0.0
            return cum_fee - anchor, asset
        quote_asset = None
        if exchange_name == ExchangeEnum.KRAKEN and pending is not None:
            quote_asset = pending.request.instrument.partition("-")[2]
        return self._resolve_fee(execution, quote_asset=quote_asset)

    @staticmethod
    def _held_cancel_defers_fill_completion(
        pending: PendingOrderState | None,
        cum_qty: float,
        expected_qty: float,
    ) -> bool:
        """Return True while a held cancel must keep tracking instead of closing as FILLED.

        A confirmed cancel with unbooked fills beyond ``cum_qty`` or a strict positive
        unfilled remainder (``cum_qty < expected_qty - 1e-12``) must not let the
        relative ``1e-6 * expected_qty`` fill tolerance close tracking early before all
        proven fills and the cancelled terminal are recorded. An exact full fill with
        no remaining unbooked cancel fill still completes the order normally.
        """
        if pending is None:
            return False
        has_cancel = pending.confirmed_requested_cancel is not None or (
            pending.stream_terminal_pending is not None
            and pending.stream_terminal_pending.exec_type in ("canceled", "expired")
        )
        if not has_cancel:
            return False
        return pending.cancel_reported_filled > cum_qty + 1e-12 or cum_qty < expected_qty - 1e-12

    def _build_execution_data(
        self,
        execution: ExecutionUpdate,
        exchange_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
        *,
        record_only: bool = False,
    ) -> tuple[str, ExecutionData]:
        """Build an ExecutionData from execution and order data.

        Args:
            execution: Execution update from exchange.
            exchange_order_id: Exchange-assigned order ID.
            original_order: Original order request data.
            exchange_name: Exchange name.
            record_only: Anchor a deferred stream fill to the durable cumulative.

        ``last_seen_cum_qty`` is deliberately NOT advanced here: it is
        COMMITTED state, advanced by :meth:`_book_correlated_fill` only
        after the publish succeeded, under the order's ``fill_lock``. A
        builder-side advance would leak tentative state to concurrent
        readers and, after a failed publish, make the venue's redelivery
        look non-advancing and drop the fill for good.

        Returns:
            Tuple of (stream_key, ExecutionData) ready for publishing.
        """
        now = datetime.now(UTC)
        topic = order_event_topic(exchange_name, original_order.instrument, OrderEventEnum.EXECUTED)
        client_id = original_order.client_order_id
        pending = self.pending_orders.get(client_id)
        fee_amount, fee_asset = self._execution_fee(execution, pending, exchange_name)
        prev_cum = 0.0
        if pending is not None:
            prev_cum = pending.last_recorded_cum_qty if record_only else pending.last_seen_cum_qty
        cum_qty, delta_size, delta_price, avg_price = self._resolve_fill_quantities(
            execution,
            prev_cum,
            tracked=pending is not None,
            exact=pending is not None
            and _use_exact_fill_delta(execution, prev_cum, exchange_name, pending.oneshot),
        )
        expected_qty = abs(float(original_order.quantity))
        status = (
            FillStatusEnum.PARTIAL
            if self._held_cancel_defers_fill_completion(pending, cum_qty, expected_qty)
            else self._determine_fill_status(execution, cum_qty, expected_qty)
        )
        return topic, ExecutionData(
            public_id=str(uuid7()),
            timestamp=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            trade_id=execution.exec_id,
            exchange_order_id=exchange_order_id,
            client_order_id=client_id,
            instrument=original_order.instrument,
            exchange=exchange_name,
            side=original_order.side,
            size=cum_qty,
            price=avg_price,
            last_size=delta_size,
            last_price=delta_price,
            fee=fee_amount,
            fee_asset=fee_asset,
            status=status,
            executed_at=execution.timestamp,
            wallet_public_id=original_order.wallet_public_id or self.wallet_public_id,
            operator_public_id=original_order.operator_public_id,
            user_public_id=original_order.user_public_id,
            liquidity_role={"m": "maker", "t": "taker"}.get(
                getattr(execution, "liquidity_ind", None) or "", "unknown"
            ),
        )

    def _is_duplicate_fill(self, execution: ExecutionUpdate, client_order_id: str) -> bool:
        """Decide whether a fill frame was already booked and must be dropped.

        Two complementary keys, checked BEFORE :meth:`_build_execution_data`
        mutates ``last_seen_cum_qty``:

        - ``exec_id`` LRU: catches venue redelivery of the same execution
          (at-least-once delivery, replays across resubscribes). Futures
          fills carry ``fill_id`` as exec id, spot carries ``exec_id``;
          recon correctives use STABLE synthetic ids
          (``recon-{oid}-c{filled}``) so re-emitting the same gap — after
          a failed publish, across restarts — dedupes here and at every
          downstream consumer instead of double-applying; a gap whose
          venue cumulative advanced gets a new id with disjoint
          durable-anchored quantities.
        - Cumulative-monotonic guard: a fill carrying absolute ``cum_qty``
          that does not ADVANCE the order's seen cumulative is a replay or
          a stale corrective. This closes the cross-key hole exec ids
          cannot: a recon corrective healed the gap under a synthetic id,
          then the real fill (a NEVER-seen exec id) arrives — and equally
          the reverse race, a stale corrective (recon always stamps
          ``cum_qty = exchange.filled``) landing after a live fill already
          advanced the cumulative. Futures live fills carry no ``cum_qty``
          so this guard never misfires there; their replay exposure is
          closed by snapshot suppression at the source plus the exec-id LRU.

        Status-only frames (no ``last_qty`` AND no ``cum_qty``) always
        pass — they carry no quantity to double-book. CUM-ONLY frames
        (walutomat polling: ``cum_qty`` without ``last_qty``) get the
        exec-id LRU check ONLY: their deterministic ``wal-`` ids make
        redelivery droppable, while an equal-cum frame under a DISTINCT
        id (the disappeared-order terminal upgrade, suffixed ``-t``)
        must pass — its cum-anchored delta is zero, so it double-books
        nothing and carries the terminal status the engine needs.

        Args:
            execution: Execution update from the exchange WebSocket.
            client_order_id: Correlated client order id.

        Returns:
            True when the frame must be dropped without publishing.
        """
        if execution.last_qty is None and execution.cum_qty is None:
            return False
        exec_id = getattr(execution, "exec_id", None)
        pending = self.pending_orders.get(client_order_id)
        if exec_id and self._has_published_exec_id(exec_id, pending):
            logger.debug(f"Skipping duplicate fill {exec_id} for {client_order_id}")
            return True
        if execution.last_qty is None:
            return False
        if (
            pending is not None
            and execution.cum_qty is not None
            and covers_fill_quantity(pending.last_seen_cum_qty, execution.cum_qty)
        ):
            logger.debug(
                f"Skipping non-advancing fill for {client_order_id}: "
                f"cum {execution.cum_qty} <= seen {pending.last_seen_cum_qty}"
            )
            return True
        return False

    def _has_published_exec_id(self, exec_id: str, pending: PendingOrderState | None) -> bool:
        """Check local publication and the order's recovered evidence."""
        return exec_id in self._seen_exec_ids or (
            pending is not None and exec_id in pending.published_exec_ids
        )

    def _register_seen_exec_id(self, exec_id: str | None) -> None:
        """Record a PUBLISHED fill's exec id in the bounded LRU.

        Registration happens only after :meth:`_publish_execution`
        succeeded: a fill whose durable venue-event write or publish
        failed must NOT be marked seen, or its redelivery would be dropped
        and the fill lost for good.

        Args:
            exec_id: Venue execution id; falsy values are ignored.
        """
        if not exec_id:
            return
        self._seen_exec_ids[exec_id] = None
        self._seen_exec_ids.move_to_end(exec_id)
        while len(self._seen_exec_ids) > _SEEN_EXEC_IDS_MAX:
            self._seen_exec_ids.popitem(last=False)

    async def _process_execution(self, execution: ExecutionUpdate) -> None:
        """Process an execution update and publish fill notification.

        Uses two-level correlation:
        1. Resolve exchange_order_id -> client_order_id via client_by_exchange
        2. Lookup order by client_order_id in pending_orders

        Cancelled/expired executions clean up maps but do not publish execution data.
        Unknown executions are buffered for TTL in case ACK arrives later (race).

        Fill booking AND cancellation handling for a tracked order run
        under the order's ``fill_lock``: the live stream task, the recon
        task, and the orphan-flush task can all deliver executions for
        the same order. An unserialized interleave lets a later fill read
        tentative (not yet published) cumulative state, and an
        unserialized cancellation can pop the pending entry out from
        under an in-flight booking — the gate, the delta computation, the
        durable write, the publish, the committed-cumulative advance, and
        any lifecycle pop must be one atomic section per order.

        Args:
            execution: Execution update from the exchange WebSocket.
        """
        exchange_name = self._get_exchange_name()
        try:
            await self._run_execution_frame(execution, exchange_name)
        except Exception as e:
            logger.error(f"[{exchange_name}] Error processing execution: {e}")

    async def _run_execution_frame(
        self, execution: ExecutionUpdate, exchange_name: OrderExchange
    ) -> None:
        """Apply one execution frame under its current holder, letting write errors raise."""
        for _attempt in range(_FILL_LOCK_RESOLVE_ATTEMPTS):
            if await self._apply_under_current_holder(execution, exchange_name):
                return
        self._retain_unresolved_fill(
            execution,
            exchange_name,
            f"its tracking changed while it waited on the fill lock "
            f"{_FILL_LOCK_RESOLVE_ATTEMPTS} times",
        )

    async def _apply_under_current_holder(
        self, execution: ExecutionUpdate, exchange_name: OrderExchange
    ) -> bool:
        """Apply one frame while the order it was correlated to still tracks it.

        A frame can wait on the fill lock while a cancel or terminal ends
        tracking. Without its holder every per-order dedupe is skipped, so a
        fill already covered by a corrective would publish again. After the
        lock is acquired the holder is checked once more. A replaced holder
        sends the frame back through correlation. When tracking ended, the
        former holder decides: a frame it already covers is a duplicate, and
        any other is kept as an unresolved fill rather than left to the orphan
        buffer, whose TTL would drop it. A failed recovery registration returns
        waiting frames to the orphan buffer for the retry. A cancel or expiry
        frame carrying a higher quantity restores tracking before proceeding.

        Returns:
            False when the holder was replaced while the frame waited.
        """
        self._cleanup_expired_orphans()
        resolved = self._resolve_execution_order(execution, exchange_name)
        if resolved is None:
            return True
        exchange_order_id, client_order_id, original_order = resolved
        holder = self.pending_orders[client_order_id]
        async with holder.fill_lock:
            current = self.pending_orders.get(client_order_id)
            if current is None and holder.recovery_failed:
                self._buffer_orphan(execution.order_id, execution, exchange_name)
                return True
            if current is not holder and execution.exec_type not in ("canceled", "expired"):
                if current is None:
                    self._settle_fill_after_tracking_ended(execution, holder, exchange_name)
                    return True
                logger.warning(
                    f"[{exchange_name}] Execution {execution.exec_id} for {client_order_id} "
                    f"waited on the fill lock while tracking changed; correlating it again"
                )
                return False
            if (
                current is None
                and execution.exec_type in ("canceled", "expired")
                and self._resume_terminal_increase(holder, execution.order_id, execution.cum_qty)
            ):
                await self._reopen_terminal_gap(holder, exchange_name)
            await self._apply_correlated_execution(
                execution, exchange_order_id, client_order_id, original_order, exchange_name
            )
        return True

    def _settle_fill_after_tracking_ended(
        self, execution: ExecutionUpdate, former: PendingOrderState, exchange_name: OrderExchange
    ) -> None:
        """Discard a frame the former holder already booked, and keep any other.

        Booked means its exec id was published, or its cumulative does not
        exceed what was booked. A frame without quantity books nothing.
        """
        exec_id = execution.exec_id
        cum = execution.cum_qty
        if (
            (execution.last_qty is None and cum is None)
            or (exec_id and self._has_published_exec_id(exec_id, former))
            or (cum is not None and covers_fill_quantity(former.last_seen_cum_qty, cum))
        ):
            logger.info(
                f"[{exchange_name}] Execution {exec_id} for {former.request.client_order_id} "
                f"arrived after tracking ended and was already booked; not booked again"
            )
            return
        self._retain_unresolved_fill(
            execution,
            exchange_name,
            "its tracking ended while it waited on the fill lock",
            exchange_order_id=former.exchange_order_id,
        )

    def _has_unresolved_fill_frames(self, exchange_order_id: str) -> bool:
        """Return True when retained unresolved fill frames still wait for this order."""
        return bool(exchange_order_id and self._unresolved_fill_frames.get(exchange_order_id))

    def _retain_unresolved_fill(
        self,
        execution: ExecutionUpdate,
        exchange_name: OrderExchange,
        reason: str,
        exchange_order_id: str | None = None,
    ) -> None:
        """Keep a fill that cannot be booked safely now, with a critical alert.

        Kept frames never expire. Reconciliation replays a frame that
        carries a cumulative once its order is tracked and unblocked, since
        the cumulative proves what is already booked. A delta-only frame
        cannot be proven that way, so it waits for an operator.
        """
        resolved_oid = execution.order_id or exchange_order_id or ""
        stored = (
            execution
            if execution.order_id or not resolved_oid
            else replace(execution, order_id=resolved_oid)
        )
        frames = self._unresolved_fill_frames.setdefault(resolved_oid, [])
        if stored not in frames:
            frames.append(stored)
        logger.critical(
            f"[{exchange_name}] Execution {stored.exec_id} for order {resolved_oid} "
            f"kept as an unresolved fill: {reason}. It is not booked or dropped; "
            f"reconciliation replays it only when its cumulative can prove what is "
            f"already booked (docs/operations.md, unresolved fill frames)"
        )

    def _unresolved_fill_settled(
        self, frame: ExecutionUpdate, cum_qty: float, pending: PendingOrderState
    ) -> bool:
        """Return True when a replayed cumulative frame is durably handled or covered."""
        exec_id = frame.exec_id
        if exec_id and (
            self._has_published_exec_id(exec_id, pending) or exec_id in pending.unpublished_fills
        ):
            return True
        return covers_fill_quantity(pending.last_seen_cum_qty, cum_qty)

    def _remove_unresolved_fill(self, exchange_order_id: str, frame: ExecutionUpdate) -> None:
        """Remove one settled frame from the order's unresolved bucket."""
        remaining = [
            kept
            for kept in self._unresolved_fill_frames.get(exchange_order_id, ())
            if kept is not frame
        ]
        if remaining:
            self._unresolved_fill_frames[exchange_order_id] = remaining
        else:
            self._unresolved_fill_frames.pop(exchange_order_id, None)

    async def _retry_unresolved_fill_frames(self) -> None:
        """Replay kept frames that carry a cumulative once their order is tracked and unblocked."""
        for exchange_order_id in tuple(self._unresolved_fill_frames):
            await self._retry_unresolved_fill_frames_for_order(exchange_order_id)

    async def _retry_unresolved_fill_frames_for_order(self, exchange_order_id: str) -> None:
        """Replay kept cumulative frames for one exchange order once tracked and unblocked."""
        if not self._has_unresolved_fill_frames(exchange_order_id):
            return
        client_order_id = self.client_by_exchange.get(exchange_order_id)
        if client_order_id is None:
            return
        pending = self.pending_orders.get(client_order_id)
        if pending is None or pending.recovery_blocked is not None:
            return
        exchange_name = self._get_exchange_name()
        async with pending.fill_lock:
            if (
                self.pending_orders.get(client_order_id) is not pending
                or pending.recovery_blocked is not None
            ):
                return
            await self._drain_unresolved_fill_frames_locked(
                pending, exchange_order_id, exchange_name
            )

    async def _retire_settled_delta_head(
        self,
        frame: ExecutionUpdate,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Retire a delta-only FIFO head only once its exact exec_id is proven published.

        If the same exec_id sits in ``pending.unpublished_fills``, publish only
        the queued durable prefix up to and including that exec_id so later
        queued fills cannot overtake retained frames behind this head. Truly
        unproven delta-only heads remain fail-closed.
        """
        exec_id = frame.exec_id
        if not exec_id:
            return False
        if exec_id in pending.unpublished_fills:
            await self._publish_queued_fills(pending, exchange_order_id, stop_after_exec_id=exec_id)
        if self._has_published_exec_id(exec_id, pending):
            self._remove_unresolved_fill(exchange_order_id, frame)
            return True
        return False

    async def _book_unresolved_cumulative_frame(
        self,
        frame: ExecutionUpdate,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Publish already-durable queued fills before booking one retained cumulative frame."""
        if not await self._publish_queued_fills(pending, exchange_order_id):
            return False
        if self.pending_orders.get(pending.request.client_order_id) is not pending:
            return True
        try:
            await self._book_single_fill(frame, exchange_order_id, pending.request, exchange_name)
        except Exception as e:
            logger.error(
                f"[{exchange_name}] Error retrying unresolved fill {frame.exec_id} "
                f"for {exchange_order_id}: {e}"
            )
            return False
        return True

    async def _drain_unresolved_fill_frames_locked(
        self,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Drain kept cumulative frames for one order while the caller holds its fill lock.

        Frames remain retained until their durable write and booking settle, so a
        transient database failure never drops the original execution ID or fee
        and never lets a later frame overtake the failed one. A delta-only head
        retires only when its exact exec_id is proven published; truly unproven
        delta-only heads stop FIFO draining fail-closed. If an earlier frame
        in the batch completed the order, any remaining covered frame is retired
        and any unbooked excess stays retained rather than being orphan-buffered.

        Returns:
            True when no unresolved fill frames remain for this order.
        """
        frames = self._unresolved_fill_frames.get(exchange_order_id)
        if not frames:
            return True
        client_order_id = pending.request.client_order_id
        for frame in tuple(frames):
            if frame.cum_qty is None:
                if not await self._retire_settled_delta_head(
                    frame, pending, exchange_order_id, exchange_name
                ):
                    return False
                continue
            if self.pending_orders.get(
                client_order_id
            ) is pending and not await self._book_unresolved_cumulative_frame(
                frame, pending, exchange_order_id, exchange_name
            ):
                return False
            if not self._unresolved_fill_settled(frame, frame.cum_qty, pending):
                return False
            self._remove_unresolved_fill(exchange_order_id, frame)
            if frame.exec_id and frame.exec_id in pending.unpublished_fills:
                break
        return not self._has_unresolved_fill_frames(exchange_order_id)

    def _retain_blocked_behind_unresolved(
        self,
        execution: ExecutionUpdate,
        pending: PendingOrderState,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> None:
        """Keep a live fill behind unresolved frames without duplicating queued or synthetic rows."""
        if (execution.exec_id or "").startswith("recon-"):
            return
        if execution.last_qty is None and execution.cum_qty is None:
            return
        if execution.exec_id and execution.exec_id in pending.unpublished_fills:
            return
        self._retain_unresolved_fill(
            execution,
            exchange_name,
            "earlier unresolved fill frames still wait for this order",
            exchange_order_id=exchange_order_id,
        )

    async def _apply_correlated_execution(
        self,
        execution: ExecutionUpdate,
        exchange_order_id: str,
        client_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
    ) -> None:
        """Handle one correlated frame: cancellation, lifecycle ack or fill.

        The caller holds the order's ``fill_lock``: the live path takes it
        per frame in :meth:`_process_execution`, and an orphan drain holds
        it across the whole buffered list in :meth:`_drain_orphans`.

        Args:
            execution: Execution update from the exchange.
            exchange_order_id: Exchange-assigned order ID.
            client_order_id: Client-assigned order ID.
            original_order: The tracked order request.
            exchange_name: Exchange name for logs.
        """
        if await self._handle_cancellation(
            execution, exchange_order_id, client_order_id, exchange_name
        ):
            return
        if await self._handle_lifecycle_ack(execution, client_order_id, exchange_name):
            return
        await self._book_correlated_fill(
            execution, exchange_order_id, client_order_id, original_order, exchange_name
        )

    async def _book_correlated_fill(
        self,
        execution: ExecutionUpdate,
        exchange_order_id: str,
        client_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
    ) -> None:
        """Publish fills in order and record later trades even if replay stalls.

        The caller holds the order's fill lock. Retry directly under that lock
        because routing through _process_execution would acquire it again.
        A stream or orphan trade may arrive only once, so persist it against
        the durable watermarks while its predecessor still awaits publication.
        Without an execution ID it cannot be queued for ordered replay.
        Leave that gap for reconciliation without advancing the durable quantity.
        A new correction may have been priced before the prefix was recorded,
        so leave it to the next reconciliation pass to recompute the gap.
        A blocked fill recovery records the fill and publishes nothing.
        """
        pending = self.pending_orders.get(client_order_id)
        if pending is not None and pending.recovery_blocked is not None:
            await self._record_blocked_fill(
                execution, pending, exchange_order_id, original_order, exchange_name
            )
            return
        if pending is not None and self._has_unresolved_fill_frames(exchange_order_id):
            if not await self._drain_unresolved_fill_frames_locked(
                pending, exchange_order_id, exchange_name
            ):
                self._retain_blocked_behind_unresolved(
                    execution, pending, exchange_order_id, exchange_name
                )
                return
            if self.pending_orders.get(client_order_id) is not pending:
                self._settle_fill_after_tracking_ended(execution, pending, exchange_name)
                return
        await self._book_fill_under_lock(
            execution, exchange_order_id, client_order_id, original_order, exchange_name
        )

    async def _book_fill_under_lock(
        self,
        execution: ExecutionUpdate,
        exchange_order_id: str,
        client_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
    ) -> None:
        """Drain unpublished fills and book one correlated fill under the order's fill lock.

        When an incoming execution matches an already-recorded unpublished fill
        ID (for example, a cross-channel WS/REST redelivery carrying a
        differently rounded venue timestamp), replay the queued durable entry
        instead of publishing the incoming frame so published ``executed_at``
        and economics stay consistent with the durable ``fill_observed`` row.

        Args:
            execution: Correlated execution update to book.
            exchange_order_id: Venue-assigned order identifier.
            client_order_id: Client-assigned order identifier.
            original_order: Tracked order request.
            exchange_name: Exchange identifier for logging and topics.
        """
        pending = self.pending_orders.get(client_order_id)
        record_only = False
        while pending is not None and pending.unpublished_fills:
            exec_id, entry = next(iter(pending.unpublished_fills.items()))
            if execution.exec_id != exec_id and (execution.exec_id or "").startswith("recon-"):
                return
            retry = self._unpublished_fill_update(
                entry, exchange_order_id, original_order, exchange_name
            )
            await self._book_single_fill(retry, exchange_order_id, original_order, exchange_name)
            if execution.exec_id == exec_id:
                return
            if self.pending_orders.get(client_order_id) is not pending:
                return
            if exec_id in pending.unpublished_fills:
                if not execution.exec_id or execution.exec_id in pending.unpublished_fills:
                    return
                if (
                    execution.cum_qty is not None
                    and execution.cum_qty <= pending.last_recorded_cum_qty + 1e-12
                ):
                    return
                record_only = True
                break
        await self._book_single_fill(
            execution, exchange_order_id, original_order, exchange_name, record_only=record_only
        )

    def _blocked_fill_cumulative_unproven(
        self,
        execution: ExecutionUpdate,
        pending: PendingOrderState,
        exchange_order_id: str,
    ) -> bool:
        """Return True when a blocked fill cannot safely anchor to a durable cumulative."""
        return (
            pending.recorded_plane_unread
            or self._has_unresolved_fill_frames(exchange_order_id)
            or (
                execution.cum_qty is None
                and (
                    pending.has_idless_recorded_fills
                    or any(recorded.startswith("recon-") for recorded in pending.recorded_exec_ids)
                )
            )
        )

    async def _record_blocked_fill(
        self,
        execution: ExecutionUpdate,
        pending: PendingOrderState,
        exchange_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
    ) -> None:
        """Record a fill for a blocked order without booking it, when that is safe.

        A quantity-less status frame carries no fill to record or retain and is
        ignored while recovery is blocked. A fill whose exec id already has a
        durable row is not recorded again: a second row could inflate the
        recovered cumulative. An id-less fill cannot be deduped or queued for
        ordered replay, so it is kept as an unresolved frame instead of
        recorded. When the durable rows were unread, the recorded cumulative is
        unknown, so the fill is kept as an unresolved frame as well. While
        earlier unresolved frames remain for the order, later blocked fills
        (both delta-only and cumulative) are retained behind them so a later
        cumulative fill cannot durably absorb an earlier unresolved frame's
        quantity at the wrong price or fee. A delta-only fill gets an additive
        cumulative, which a recorded recon corrective or id-less row may
        already cover, so it is kept too.
        """
        if execution.last_qty is None and execution.cum_qty is None:
            return
        exec_id = execution.exec_id
        client_order_id = original_order.client_order_id
        if exec_id and exec_id in pending.recorded_exec_ids:
            logger.warning(
                f"[{exchange_name}] Fill {exec_id} for {client_order_id} already has a "
                f"durable row; not recorded again while fill recovery is blocked"
            )
            return
        if not exec_id or self._blocked_fill_cumulative_unproven(
            execution, pending, exchange_order_id
        ):
            reason = (
                f"fill recovery is blocked ({pending.recovery_blocked}) and the fill has "
                f"no execution id"
                if not exec_id
                else f"fill recovery is blocked ({pending.recovery_blocked}) and its "
                f"recorded cumulative cannot be proven"
            )
            self._retain_unresolved_fill(
                execution,
                exchange_name,
                reason,
                exchange_order_id=exchange_order_id,
            )
            return
        logger.error(
            f"[{exchange_name}] Fill {exec_id} for {client_order_id} "
            f"recorded but NOT booked: fill recovery is blocked "
            f"({pending.recovery_blocked})"
        )
        await self._book_single_fill(
            execution, exchange_order_id, original_order, exchange_name, record_only=True
        )

    def _retire_duplicate_replay(
        self, execution: ExecutionUpdate, pending: PendingOrderState | None
    ) -> None:
        """Restore the published quantity only. Seeding already counted the fee by ID."""
        exec_id = execution.exec_id
        if pending is None or not exec_id or exec_id not in pending.unpublished_fills:
            return
        entry = pending.unpublished_fills.pop(exec_id)
        pending.unpublished_fees.pop(exec_id)
        cum = entry["cum_fill_size"] if isinstance(entry, dict) else entry.cum_qty
        if (
            self._has_published_exec_id(exec_id, pending)
            and cum is not None
            and cum > pending.last_seen_cum_qty + 1e-12
        ):
            pending.last_seen_cum_qty = cum

    async def _book_single_fill(
        self,
        execution: ExecutionUpdate,
        exchange_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
        *,
        record_only: bool = False,
    ) -> None:
        """Dedupe, persist, publish and commit one fill under the order lock.

        Check duplicates after replay because a retry can advance the
        committed cumulative past the incoming frame.

        The durable venue-event row's ``fill_size`` anchoring depends on
        what the frame carries. Replay (``TradeService.apply_venue_event``)
        dedupes rows by exec id and sums ``fill_size`` additively across
        DISTINCT fills, so:

        - CUM-CARRYING frames anchor to the DURABLE watermark
          (``last_recorded_cum_qty``): the gap since the last persisted
          row. The venue's raw ``last_qty`` would underbook when the
          predecessor's durable write failed (its quantity exists in no
          row), and the publish-anchored absorbed delta would overbook
          when the predecessor's row DID persist and only its publish
          failed. The watermark advances right after the record succeeds
          — before the publish — because it tracks DB truth, not engine
          truth.
        - DELTA-ONLY frames (futures: no ``cum_qty``) write the venue's
          own ``last_qty``: their ``fill.size`` is fabricated from the
          COMMITTED cumulative, which lags venue truth after a publish
          failure, and a watermark gap computed from a fabricated
          cumulative would write a zero row for a real, distinct fill —
          underbooking replay. Redelivered duplicates of the SAME fill
          re-write rows under the same exec id, which replay dedupes.

        Args:
            execution: Execution update from the exchange WebSocket.
            exchange_order_id: Venue-assigned order id.
            original_order: Original order request data.
            exchange_name: Exchange identifier.
            record_only: Queue the durable fill while its predecessor awaits publication.
        """
        client_order_id = original_order.client_order_id
        durable_holder = self.pending_orders.get(client_order_id)
        if self._is_duplicate_fill(execution, client_order_id):
            self._retire_duplicate_replay(execution, durable_holder)
            return
        if durable_holder is not None and durable_holder.oneshot is None:
            durable_holder.oneshot = await self._recovered_oneshot(client_order_id, exchange_name)
        if self._defers_unproven_native_cum_jump(
            execution, durable_holder, record_only=record_only
        ):
            assert durable_holder is not None
            anchor = (
                durable_holder.last_recorded_cum_qty
                if record_only
                else durable_holder.last_seen_cum_qty
            )
            logger.warning(
                f"[{exchange_name}] Holding cumulative-jump execution {execution.exec_id} "
                f"for {client_order_id} (cum_qty={execution.cum_qty}, "
                f"last_qty={execution.last_qty}, anchor={anchor}, record_only={record_only}, "
                f"oneshot={durable_holder.oneshot}) until native order-fill recovery replays "
                "the missing prefix"
            )
            return
        topic, fill = self._build_execution_data(
            execution, exchange_order_id, original_order, exchange_name, record_only=record_only
        )
        accounting = self._resolve_fill_accounting(execution, fill, durable_holder)
        if accounting.is_fill_frame and self._published_fill_harmful(fill):
            logger.error(
                f"ExchangeExecutorService: refusing to book a malformed fill frame for "
                f"{client_order_id} (published last_size={fill.last_size}, "
                f"price={fill.last_price}, side={fill.side}) — dropping the fill "
                f"entirely rather than writing poison to the durable plane or "
                f"publishing a corrupt economics delta to the engine; reconciliation "
                f"recovers a lost fill, a mis-booked one corrupts a position"
            )
            return None
        await self._record_correlated_fill_event(
            execution, fill, accounting, exchange_order_id, original_order, exchange_name
        )
        self._advance_durable_fill_watermark(durable_holder, fill, accounting, execution)
        if record_only or not await self._publish_execution(topic, fill):
            return
        self._advance_committed_fill_watermark(durable_holder, fill, accounting)
        self._register_fill_exec_id(execution, accounting)
        order_terminal = await self._persist_correlated_fill(
            execution, fill, client_order_id, self.wallet_public_id
        )
        self._remove_filled_order(order_terminal, client_order_id, exchange_order_id, exchange_name)

    def _defers_unproven_native_cum_jump(
        self,
        execution: ExecutionUpdate,
        holder: PendingOrderState | None,
        *,
        record_only: bool,
    ) -> bool:
        """Return True when a cumulative stream jump must wait for native per-fill recovery."""
        if (
            holder is None
            or holder.oneshot is False
            or not self._native_order_fill_source_is_implemented()
        ):
            return False
        if execution.cum_qty is None or (
            execution.exec_id is not None and execution.exec_id.startswith("recon-")
        ):
            return False
        anchor_cum = holder.last_recorded_cum_qty if record_only else holder.last_seen_cum_qty
        expected_last = 0.0 if execution.last_qty is None else execution.last_qty
        cum_gap = _fill_delta(execution.cum_qty, anchor_cum, True)
        tolerance = max(1e-12, abs(expected_last) * 1e-6)
        return cum_gap - expected_last > tolerance

    async def _recovered_oneshot(
        self, client_order_id: str, exchange: OrderExchange
    ) -> bool | None:
        """Restore the journaled cash marker for an order adopted on restart.

        Returns:
            True or False once the journal answers. ``None`` when the lookup
            failed. Until the next fill or terminal retries, the recorded and published
            deltas both use exact arithmetic.
        """
        if exchange != ExchangeEnum.KRAKEN or not isinstance(self.repository, SQLAlchemyRepository):
            return False
        try:
            return await is_oneshot_client(self.repository, client_order_id, self.wallet_public_id)
        except Exception as exc:
            logger.warning(
                "Could not classify recovered Kraken order {} for exact fill accounting: {}",
                client_order_id,
                type(exc).__name__,
            )
            return None

    @staticmethod
    def _fill_economics_sound(size: float, price: float, side: str) -> bool:
        """Return True when a POSITIVE-quantity fill's economics are sound.

        Defense-in-depth bulwark mirroring the recovery-side verifier
        (``TraderCoordinator._fill_events_sound``): the durable
        ``fill_observed`` plane and the engine's live fill path both
        trust these three values, so a positive fill must carry a finite
        positive price and a ``buy``/``sell`` side. Size is required
        positive here; the zero and negative cases are decided by the
        callers (``_published_fill_harmful`` for the publish side,
        ``_record_correlated_fill_event`` for the durable write), because
        a zero-quantity frame is a legitimate no-op terminal-status
        publish while a negative quantity is always corruption.
        """
        return (
            isinstance(size, int | float)
            and isinstance(price, int | float)
            and math.isfinite(size)
            and math.isfinite(price)
            and size > 0
            and price > 0
            and str(side or "").lower() in (TradeSideEnum.BUY, TradeSideEnum.SELL)
        )

    def _published_fill_harmful(self, fill: ExecutionData) -> bool:
        """Return True when publishing this fill would corrupt the engine.

        The engine's live fill path (``apply_fill``) folds the PUBLISHED
        delta (``fill.last_size`` at ``fill.last_price``) with no
        economics guard of its own, so a corrupt published delta poisons
        the live position, cash, turnover, and the persisted checkpoint
        for the process lifetime (the next-restart digest then
        fail-closed quarantines it, but the intra-process corruption is
        real). A published delta is harmful when its size is non-finite
        or negative (a spurious reduction, e.g. a futures bust or a
        cumulative regressing after a NaN poll), or when a POSITIVE size
        carries an unsound price or side. A published size of exactly
        zero is a legitimate no-op: terminal-status frames (and the
        walutomat ``-t`` zero-delta upgrade) publish a zero delta to
        carry FILLED status without moving the position, so they must
        NOT be aborted regardless of the (unused) price.
        """
        size = fill.last_size
        if not isinstance(size, int | float) or not math.isfinite(size) or size < 0:
            return True
        if size == 0:
            return False
        return not self._fill_economics_sound(size, fill.last_price, fill.side)

    def _resolve_fill_accounting(
        self,
        execution: ExecutionUpdate,
        fill: ExecutionData,
        durable_holder: PendingOrderState | None,
    ) -> _FillAccounting:
        """Resolve durable quantity and fee deltas for one correlated fill."""
        is_fill_frame = execution.last_qty is not None or execution.cum_qty is not None
        if durable_holder is not None and fill.trade_id in durable_holder.unpublished_fees:
            return _FillAccounting(
                is_fill_frame=is_fill_frame,
                durable_size=0.0,
                durable_fee=0.0,
                frame_cum_fee=None,
                frame_cum_fee_asset="",
            )
        if durable_holder is not None and execution.cum_qty is not None:
            durable_size = max(
                0.0,
                _fill_delta(
                    fill.size,
                    durable_holder.last_recorded_cum_qty,
                    _use_exact_fill_delta(
                        execution,
                        durable_holder.last_recorded_cum_qty,
                        fill.exchange,
                        durable_holder.oneshot,
                    ),
                ),
            )
        elif execution.last_qty is not None:
            durable_size = execution.last_qty
        else:
            durable_size = fill.last_size
        frame_cum_fee = getattr(execution, "cum_fee", None)
        frame_cum_fee_asset = getattr(execution, "cum_fee_currency", None) or ""
        if durable_holder is not None and frame_cum_fee is not None:
            durable_fee = frame_cum_fee - durable_holder.last_recorded_fee.get(
                frame_cum_fee_asset, 0.0
            )
        else:
            durable_fee = fill.fee
        return _FillAccounting(
            is_fill_frame=is_fill_frame,
            durable_size=durable_size,
            durable_fee=durable_fee,
            frame_cum_fee=frame_cum_fee,
            frame_cum_fee_asset=frame_cum_fee_asset,
        )

    async def _record_correlated_fill_event(
        self,
        execution: ExecutionUpdate,
        fill: ExecutionData,
        accounting: _FillAccounting,
        exchange_order_id: str,
        original_order: OrderRequestData,
        exchange_name: OrderExchange,
    ) -> None:
        """Persist the venue-event row for one correlated fill.

        A zero (or non-finite) durable size carries no fill accounting —
        status-only frames and the zero-delta terminal upgrade
        (walutomat ``-t``) reach here to let the publish carry terminal
        STATUS to the engine, but must NOT write a zero-size
        ``fill_observed`` row: the recovery-side verifier rejects a
        zero-size fill as malformed, so persisting one would quarantine
        the whole shard on the next restart. The publish still runs in
        the caller; only the durable fill row is suppressed. A malformed
        REAL fill (positive size, bad price/side) never reaches here —
        :meth:`_book_correlated_fill` aborts the whole booking first.
        """
        if not (
            isinstance(accounting.durable_size, int | float)
            and math.isfinite(accounting.durable_size)
            and accounting.durable_size > 0
        ):
            return
        raw_tid = getattr(execution, "trade_id", None)
        await self._record_venue_event(
            {
                "event_type": "fill_observed",
                "exchange_name": exchange_name,
                "instrument": fill.instrument,
                "exchange_order_id": exchange_order_id,
                "client_order_id": fill.client_order_id,
                "side": fill.side,
                "status": fill.status,
                "fill_price": fill.last_price,
                "fill_size": accounting.durable_size,
                "cum_fill_size": fill.size,
                "fee": accounting.durable_fee,
                "fee_asset": fill.fee_asset,
                "exec_id": getattr(execution, "exec_id", None),
                "trade_id": str(raw_tid) if raw_tid else None,
                "payload_json": _fee_breakdown_payload(
                    execution, accounting.durable_size, fill.last_size
                ),
                "venue_timestamp": getattr(execution, "timestamp", None),
                "strategy_tag": original_order.strategy_tag,
                "liquidity_role": fill.liquidity_role,
            }
        )

    def _advance_durable_fill_watermark(
        self,
        durable_holder: PendingOrderState | None,
        fill: ExecutionData,
        accounting: _FillAccounting,
        execution: ExecutionUpdate,
    ) -> None:
        """Only a new durable fill can advance the recorded commission.

        Every venue queues an ID-bearing fill until its publish succeeds.
        A later fill then cannot absorb its quantity under another ID,
        and recovery replays it under its own ID.
        """
        if durable_holder is None or not accounting.is_fill_frame:
            return
        durable_holder.last_recorded_cum_qty = max(durable_holder.last_recorded_cum_qty, fill.size)
        if accounting.durable_size <= 0:
            return
        if fill.trade_id:
            durable_holder.recorded_exec_ids.add(fill.trade_id)
            durable_holder.unpublished_fees[fill.trade_id] = (
                accounting.durable_fee,
                fill.fee_asset,
            )
            durable_holder.unpublished_fills[fill.trade_id] = execution
        else:
            durable_holder.has_idless_recorded_fills = True
        if accounting.frame_cum_fee is not None:
            durable_holder.last_recorded_fee[accounting.frame_cum_fee_asset] = (
                accounting.frame_cum_fee
            )
        elif accounting.durable_fee:
            fee_key = fill.fee_asset or ""
            durable_holder.last_recorded_fee[fee_key] = (
                durable_holder.last_recorded_fee.get(fee_key, 0.0) + accounting.durable_fee
            )

    def _advance_committed_fill_watermark(
        self,
        committed: PendingOrderState | None,
        fill: ExecutionData,
        accounting: _FillAccounting,
    ) -> None:
        """Advance published fill and fee watermarks after a successful publish."""
        if committed is None or not accounting.is_fill_frame:
            return
        committed.last_seen_cum_qty = max(committed.last_seen_cum_qty, fill.size)
        if fill.trade_id:
            committed.published_exec_ids.add(fill.trade_id)
            committed.unpublished_fills.pop(fill.trade_id, None)
            committed.unpublished_fees.pop(fill.trade_id, None)
        if accounting.frame_cum_fee is not None:
            committed.last_published_fee[accounting.frame_cum_fee_asset] = accounting.frame_cum_fee
        elif fill.fee:
            fee_key = fill.fee_asset or ""
            committed.last_published_fee[fee_key] = (
                committed.last_published_fee.get(fee_key, 0.0) + fill.fee
            )

    def _register_fill_exec_id(
        self,
        execution: ExecutionUpdate,
        accounting: _FillAccounting,
    ) -> None:
        """Register the execution id once a real fill was published."""
        if accounting.is_fill_frame:
            self._register_seen_exec_id(getattr(execution, "exec_id", None))

    @staticmethod
    def _has_unpersisted_fill_row(
        execs: list[ExecutionRow], fill_rows: list[VenueEventRow]
    ) -> bool:
        """Return whether any id-bearing fill_observed row lacks an Execution row."""
        persisted = {row.get("exec_id") for row in execs if row.get("exec_id")}
        return any(row["exec_id"] and row["exec_id"] not in persisted for row in fill_rows)

    async def _load_checkpoint_watermark_safe(
        self,
        repository: SQLAlchemyRepository,
        *,
        wallet_public_id: str,
        exchange: str,
        client_order_id: str,
    ) -> CheckpointFillWatermark | None:
        """Load exact booked execution keys for an order without raising into recovery."""
        if getattr(repository, "session_factory", None) is None:
            return None
        try:
            return await get_checkpoint_fill_watermark(
                repository,
                wallet_public_id=wallet_public_id,
                exchange=exchange,
                client_order_id=client_order_id,
            )
        except Exception as exc:
            logger.warning(
                f"[{self._get_exchange_name()}] Recovery: booked-fill keys unreadable for "
                f"{client_order_id}: {exc}"
            )
            return None

    def _client_db_persistence_enabled(self) -> bool:
        """Return whether SQL repository and exchange-client persistence are both wired."""
        return (
            self.exchange_client is not None
            and isinstance(self.repository, SQLAlchemyRepository)
            and getattr(self.exchange_client, "repository", self.repository) is not None
            and getattr(self.exchange_client, "_tracker", True) is not None
        )

    async def _ensure_order_row(
        self,
        pending: PendingOrderState,
        exchange_name: OrderExchange,
        *,
        snapshot: ExchangeOrderSnapshot | None = None,
    ) -> bool:
        """Ensure a tracked accepted or filled order has durable ``orders`` IDs."""
        if pending.db_order_id is not None and pending.order_public_id is not None:
            return True
        if not self._client_db_persistence_enabled():
            return False
        resolved_snapshot = snapshot if snapshot is not None else _synthetic_order_snapshot(pending)
        if resolved_snapshot is None:
            return False
        repaired = await self._repair_adopted_order_row(pending.request, resolved_snapshot, pending)
        if not repaired or pending.db_order_id is None or pending.order_public_id is None:
            logger.warning(
                f"[{exchange_name}] Order row still missing for "
                f"{pending.request.client_order_id}; keeping tracking active for retry"
            )
            return False
        return True

    def _event_has_publication_witness(
        self,
        event: VenueEventRow,
        pending: PendingOrderState,
        checkpoint: CheckpointFillWatermark | None,
    ) -> bool:
        """Return whether durable or in-process evidence proves the fill already published."""
        exec_id = event.get("exec_id")
        if exec_id and self._has_published_exec_id(exec_id, pending):
            return True
        return checkpoint is not None and is_fill_booked_by_checkpoint(checkpoint, event)

    @staticmethod
    def _existing_execution_markers(
        existing: list[ExecutionRow], exclude_exec_ids: frozenset[str]
    ) -> tuple[set[str], Counter[tuple[float, float]]]:
        """Collect existing execution IDs and id-less size-price counts."""
        existing_ids = set(exclude_exec_ids)
        idless_counts: Counter[tuple[float, float]] = Counter()
        for row in existing:
            row_exec = row.get("exec_id")
            row_trade = row.get("trade_id")
            if row_exec or row_trade:
                if row_exec:
                    existing_ids.add(str(row_exec))
                if row_trade:
                    existing_ids.add(str(row_trade))
                continue
            key = _idless_execution_key(row.get("size"), row.get("price"))
            if key is not None:
                idless_counts[key] += 1
        return existing_ids, idless_counts

    @staticmethod
    def _event_already_persisted(
        event: VenueEventRow,
        existing_ids: set[str],
        idless_counts: Counter[tuple[float, float]],
        *,
        skip_idless: bool,
    ) -> bool:
        """Return whether ``event`` should be skipped because an execution row already exists."""
        exec_id = event.get("exec_id")
        trade_id = event.get("trade_id")
        if skip_idless and not exec_id and not trade_id:
            return True
        if (exec_id and exec_id in existing_ids) or (trade_id and str(trade_id) in existing_ids):
            return True
        if not exec_id and not trade_id:
            key = _idless_execution_key(event.get("fill_size"), event.get("fill_price"))
            if key is not None and idless_counts[key] > 0:
                idless_counts[key] -= 1
                return True
        return False

    async def _witness_allows_backfill(
        self,
        event: VenueEventRow,
        pending: PendingOrderState,
        scope: OrderIdentityScope,
        checkpoint_cache: list[CheckpointFillWatermark | None],
    ) -> bool:
        """Check in-process or durable checkpoint proof before backfilling ``event``."""
        cached = checkpoint_cache[0] if checkpoint_cache else None
        if self._event_has_publication_witness(event, pending, cached):
            return True
        if checkpoint_cache:
            return False
        assert isinstance(self.repository, SQLAlchemyRepository)
        loaded = await self._load_checkpoint_watermark_safe(
            self.repository,
            wallet_public_id=scope.wallet_public_id,
            exchange=scope.exchange,
            client_order_id=pending.request.client_order_id,
        )
        checkpoint_cache.append(loaded)
        return self._event_has_publication_witness(event, pending, loaded)

    @staticmethod
    def _record_backfilled_event_ids(event: VenueEventRow, existing_ids: set[str]) -> None:
        """Record newly persisted execution and trade IDs into ``existing_ids``."""
        exec_id = event.get("exec_id")
        trade_id = event.get("trade_id")
        if exec_id:
            existing_ids.add(exec_id)
        if trade_id:
            existing_ids.add(str(trade_id))

    async def _backfill_missing_executions(
        self,
        pending: PendingOrderState,
        exchange_name: OrderExchange,
        *,
        exclude_exec_ids: frozenset[str] = frozenset(),
        skip_idless: bool = False,
    ) -> bool:
        """Insert missing ``executions`` rows only for fills proven already published."""
        if not self._client_db_persistence_enabled() or pending.order_public_id is None:
            return True
        assert isinstance(self.repository, SQLAlchemyRepository)
        assert self.exchange_client is not None
        cid = pending.request.client_order_id
        scope = OrderIdentityScope(
            exchange=exchange_name,
            instrument=pending.request.instrument,
            mode=pending.request.mode,
            wallet_public_id=pending.request.wallet_public_id or self.wallet_public_id,
            exchange_order_id=pending.exchange_order_id,
            instrument_public_id=pending.instrument_public_id,
            order_public_id=pending.order_public_id,
        )
        try:
            raw_events = await self.repository.get_fill_venue_events_for_order_identity(
                cid, scope.wallet_public_id, scope.mode, exchange_name, scope
            )
            existing = await self.repository.get_executions_for_order(
                pending.order_public_id, datetime.now(UTC), clock_free=True
            )
        except Exception as exc:
            logger.warning(f"[{exchange_name}] Recon: fill backfill skipped for {cid}: {exc}")
            return False
        existing_ids, idless_counts = self._existing_execution_markers(existing, exclude_exec_ids)
        checkpoint_cache: list[CheckpointFillWatermark | None] = []
        all_persisted = True
        for event in TradeService.dedup_fill_events(raw_events):
            if self._event_already_persisted(
                event, existing_ids, idless_counts, skip_idless=skip_idless
            ):
                continue
            update = _execution_update_from_venue_event(
                event, pending.request, pending.exchange_order_id or ""
            )
            if update is None or not await self._witness_allows_backfill(
                event, pending, scope, checkpoint_cache
            ):
                continue
            persisted = await self.exchange_client._log_execution_to_db(
                order_public_id=pending.order_public_id,
                execution=update,
                wallet_public_id=self.wallet_public_id,
                operator_public_id=pending.request.operator_public_id,
                delta_size=event["fill_size"],
                delta_price=event["fill_price"],
                fee=event["fee"],
                fee_asset=event["fee_asset"],
                status=event["status"],
            )
            if not persisted:
                all_persisted = False
                continue
            self._record_backfilled_event_ids(event, existing_ids)
        return all_persisted

    async def _persisted_executions_filled_size(self, pending: PendingOrderState) -> float | None:
        """Return the sum of durably persisted executions for ``pending``, or None on error."""
        if pending.order_public_id is None or not isinstance(self.repository, SQLAlchemyRepository):
            return None
        try:
            execs = await self.repository.get_executions_for_order(
                pending.order_public_id, datetime.now(UTC), clock_free=True
            )
        except Exception as exc:
            logger.warning(
                f"[{self._get_exchange_name()}] Recon: could not read persisted executions "
                f"for {pending.request.client_order_id}: {exc}"
            )
            return None
        return math.fsum(float(row["size"]) for row in execs if is_positive_finite(row.get("size")))

    async def _open_backfill_filled_size(self, pending: PendingOrderState) -> float | None:
        """Return partial persisted fill quantity safe to project onto an ``OPEN`` order row."""
        persisted_qty = await self._persisted_executions_filled_size(pending)
        expected_qty = abs(float(pending.request.quantity))
        if persisted_qty is None or covers_fill_quantity(persisted_qty, expected_qty):
            return None
        return persisted_qty

    async def _sync_backfilled_order_filled_size(self, pending: PendingOrderState) -> None:
        """Align an open ``orders`` row's ``filled_size`` with partial backfilled executions."""
        if self.exchange_client is None or pending.db_order_id is None:
            return
        persisted_qty = await self._open_backfill_filled_size(pending)
        if persisted_qty is None:
            return
        new_id = await self.exchange_client._log_order_update_to_db(
            db_order_id=pending.db_order_id,
            status=ExchangeOrderStatusEnum.OPEN,
            filled_size=persisted_qty,
        )
        if new_id is not None:
            pending.db_order_id = new_id

    @cached_property
    def _incomplete_missing_row_entries(self) -> dict[str, MissingOrderCommand]:
        """Missing-row commands whose recreated ``orders`` row still awaits backfill or close."""
        return {}

    async def _recover_orders_missing_db_row(
        self, exchange_name: OrderExchange, adopted: set[str]
    ) -> None:
        """Recover accepted or filled commands whose ``orders`` row was never written."""
        if not isinstance(self.repository, SQLAlchemyRepository) or self.exchange_client is None:
            return
        try:
            missing = await get_commands_missing_order_row(
                self.repository,
                exchange_name,
                self.wallet_public_id,
                limit=_MISSING_ORDER_RECOVERY_MAX,
            )
        except Exception as exc:
            logger.warning(f"[{exchange_name}] Recon: missing-order-row query failed: {exc}")
            return
        queued = dict(self._incomplete_missing_row_entries)
        for entry in missing:
            queued[entry.command["client_order_id"]] = entry
        for cid, entry in queued.items():
            if cid in self.pending_orders or cid in adopted:
                self._incomplete_missing_row_entries.pop(cid, None)
                continue
            await self._recover_one_missing_order_row(entry, exchange_name)

    async def _fetch_missing_order_snapshot(
        self, entry: MissingOrderCommand, cid: str, exchange_name: OrderExchange
    ) -> ExchangeOrderSnapshot | None:
        """Look up a missing-row order by venue ID first, falling back to verified client ID."""
        client = self._require_exchange_client()
        instrument = entry.command["instrument"]
        if entry.exchange_order_id:
            try:
                async with asyncio.timeout(_AMBIGUOUS_VERIFY_TIMEOUT_S):
                    by_id: ExchangeOrderSnapshot | None = await client.get_order(
                        entry.exchange_order_id, instrument
                    )
                if by_id is not None:
                    if by_id.id != entry.exchange_order_id:
                        logger.critical(
                            f"[{exchange_name}] Recon: get_order({entry.exchange_order_id!r}) "
                            f"for {cid} returned mismatched venue id {by_id.id!r}; refusing"
                        )
                        return None
                    return by_id
            except Exception as exc:
                logger.warning(
                    f"[{exchange_name}] Recon: get_order({entry.exchange_order_id}) "
                    f"failed during missing-row recovery for {cid}: {exc}"
                )
        try:
            async with asyncio.timeout(_AMBIGUOUS_VERIFY_TIMEOUT_S):
                snapshot = await client.find_order_by_client_id(cid, instrument)
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Recon: find_order_by_client_id failed during "
                f"missing-row recovery for {cid}: {exc}"
            )
            return None
        if snapshot is None:
            return None
        if getattr(snapshot, "client_order_id", None) != cid:
            logger.critical(
                f"[{exchange_name}] Recon: client-ID lookup for {cid} returned snapshot "
                f"{snapshot.id!r} with client_order_id {getattr(snapshot, 'client_order_id', None)!r}; "
                "refusing unconfirmed snapshot"
            )
            return None
        if entry.exchange_order_id and snapshot.id != entry.exchange_order_id:
            logger.critical(
                f"[{exchange_name}] Recon: client-ID lookup for {cid} returned venue id "
                f"{snapshot.id!r}, expected {entry.exchange_order_id!r}; refusing"
            )
            return None
        return snapshot

    async def _durable_executions_cover_snapshot(
        self,
        order_public_id: str,
        snapshot: ExchangeOrderSnapshot,
        cid: str,
        exchange_name: OrderExchange,
    ) -> bool:
        """Return whether durable ``executions`` rows cover ``snapshot.filled``."""
        if not getattr(snapshot, "filled_reported", True):
            return False
        if not is_positive_finite(snapshot.filled):
            return True
        assert isinstance(self.repository, SQLAlchemyRepository)
        try:
            execs = await self.repository.get_executions_for_order(
                order_public_id, datetime.now(UTC), clock_free=True
            )
        except Exception as exc:
            logger.warning(
                f"[{exchange_name}] Recon: executions coverage check failed for {cid}: {exc}"
            )
            return False
        persisted_qty = math.fsum(
            float(row["size"]) for row in execs if is_positive_finite(row.get("size"))
        )
        return covers_fill_quantity(persisted_qty, float(snapshot.filled))

    async def _adopt_uncovered_missing_order_row(
        self,
        entry: MissingOrderCommand,
        pending: PendingOrderState,
        snapshot: ExchangeOrderSnapshot,
        exchange_name: OrderExchange,
    ) -> None:
        """Route a recreated ``orders`` row with live state or uncovered fills into tracking."""
        cid = pending.request.client_order_id
        if not await self._seed_adoption_watermarks(pending, cid, exchange_order_id=snapshot.id):
            self._incomplete_missing_row_entries[cid] = entry
            return
        self._incomplete_missing_row_entries.pop(cid, None)
        self.pending_orders[cid] = pending
        logger.warning(
            f"[{exchange_name}] Recon: recreated orders row for {cid} "
            f"(venue_id={snapshot.id}, status={snapshot.status}, filled={snapshot.filled}) "
            "requires live tracking or fill-gap reconciliation; adopting"
        )
        await self._adopt_found_order(pending.request, pending, snapshot)

    async def _finalize_recovered_missing_order_row(
        self,
        entry: MissingOrderCommand,
        pending: PendingOrderState,
        snapshot: ExchangeOrderSnapshot,
        exchange_name: OrderExchange,
    ) -> None:
        """Project terminal status onto a recreated ``orders`` row whose fills are covered."""
        assert pending.db_order_id is not None
        cid = pending.request.client_order_id
        status = _order_row_status_from_snapshot(snapshot)
        updated_id = await self._require_exchange_client()._log_order_update_to_db(
            db_order_id=pending.db_order_id,
            status=status,
            filled_size=snapshot.filled,
            average_price=snapshot.average_price,
        )
        if updated_id is None:
            self._incomplete_missing_row_entries[cid] = entry
            return
        self._incomplete_missing_row_entries.pop(cid, None)
        logger.warning(
            f"[{exchange_name}] Recon: recovered missing orders row for {cid} "
            f"(venue_id={snapshot.id}, status={status}, filled={snapshot.filled})"
        )

    async def _recover_one_missing_order_row(
        self, entry: MissingOrderCommand, exchange_name: OrderExchange
    ) -> None:
        """Recreate one missing ``orders`` row and backfill or reconcile its fills."""
        cid = entry.command["client_order_id"]
        order = self._reconstruct_dispatched_order(entry.command, cid, exchange_name)
        if order is None:
            return
        snapshot = await self._fetch_missing_order_snapshot(entry, cid, exchange_name)
        if snapshot is None:
            return
        if not self._can_address_snapshot(snapshot, cid, instrument=order.instrument):
            return
        pending = PendingOrderState(request=order, exchange_order_id=snapshot.id)
        if not await self._ensure_order_row(pending, exchange_name, snapshot=snapshot):
            return
        backfilled = await self._backfill_missing_executions(pending, exchange_name)
        if not backfilled:
            self._incomplete_missing_row_entries[cid] = entry
            logger.warning(
                f"[{exchange_name}] Recon: deferred status projection for {cid} "
                f"(venue_id={snapshot.id}, filled={snapshot.filled}) because execution "
                "backfill failed; queued recreated open row for retry"
            )
            return
        assert pending.order_public_id is not None
        covered = await self._durable_executions_cover_snapshot(
            pending.order_public_id, snapshot, cid, exchange_name
        )
        if _classify_recovery_snapshot(snapshot) != "terminal" or not covered:
            await self._adopt_uncovered_missing_order_row(entry, pending, snapshot, exchange_name)
            return
        await self._finalize_recovered_missing_order_row(entry, pending, snapshot, exchange_name)

    async def _persist_correlated_fill(
        self,
        execution: ExecutionUpdate,
        fill: ExecutionData,
        client_order_id: str,
        wallet_public_id: str,
    ) -> bool:
        """Persist execution and order status rows after a successful publish.

        Fill truth (PnL Phase 1): the order-row update forwards the
        venue-true CUMULATIVE (:meth:`_resolve_persisted_cumulative`)
        and the RAW venue ``average_price`` (``fill.price`` may be a
        delta-price fallback and must not be persisted as an average),
        and the returned successor id re-points
        ``pending.db_order_id`` — a multi-partial order is not popped
        from tracking, so a stale id would make the second partial's
        SCD2 update collide with the active-unique index and silently
        fail.

        The order row is projected CLOSED only when the fill AFFIRMATIVELY
        terminalizes it (:meth:`_fill_terminalizes_order`), not merely on a
        ``FILLED`` verdict: a quantity-less acknowledgement that
        :func:`to_fill_status` defaults to ``FILLED`` must leave a resting
        order OPEN. The returned bool is that terminal decision and drives
        whether the caller drops the order from tracking.

        Returns:
            Whether the fill closed the order row (drives removal from tracking).
        """
        pending = self.pending_orders.get(client_order_id)
        if pending is None or self.exchange_client is None:
            return fill.status == FillStatusEnum.FILLED
        has_sql_repo = self._client_db_persistence_enabled()
        if has_sql_repo and (pending.db_order_id is None or pending.execution_backfill_pending):
            exchange_name = self._get_exchange_name()
            if await self._ensure_order_row(pending, exchange_name):
                exclude = frozenset({execution.exec_id}) if execution.exec_id else frozenset()
                pending.execution_backfill_pending = not await self._backfill_missing_executions(
                    pending,
                    exchange_name,
                    exclude_exec_ids=exclude,
                    skip_idless=execution.exec_id is None,
                )
        if pending.order_public_id is not None:
            logged_current = await self.exchange_client._log_execution_to_db(
                order_public_id=pending.order_public_id,
                execution=execution,
                wallet_public_id=wallet_public_id,
                operator_public_id=pending.request.operator_public_id,
                delta_size=fill.last_size,
                delta_price=fill.last_price,
                fee=fill.fee,
                fee_asset=fill.fee_asset,
                status=fill.status,
            )
            if has_sql_repo and not logged_current:
                pending.execution_backfill_pending = True
        if pending.db_order_id is None:
            return False if has_sql_repo else fill.status == FillStatusEnum.FILLED
        expected_qty = abs(float(pending.request.quantity))
        persisted_cum = await self._resolve_persisted_cumulative(
            execution, fill, client_order_id, pending
        )
        order_terminal = not pending.execution_backfill_pending and self._fill_terminalizes_order(
            fill, execution, persisted_cum, expected_qty
        )
        order_filled_size = (
            await self._open_backfill_filled_size(pending)
            if pending.execution_backfill_pending
            else persisted_cum
        )
        db_status = (
            ExchangeOrderStatusEnum.CLOSED if order_terminal else ExchangeOrderStatusEnum.OPEN
        )
        new_db_order_id = await self.exchange_client._log_order_update_to_db(
            db_order_id=pending.db_order_id,
            status=db_status,
            filled_size=order_filled_size,
            average_price=execution.average_price,
        )
        if new_db_order_id is not None:
            pending.db_order_id = new_db_order_id
            if db_status == ExchangeOrderStatusEnum.OPEN and isinstance(
                pending.terminal_row_projection, ExchangeOrderStatusEnum
            ):
                pending.terminal_row_projection = "pending"
        return order_terminal

    async def _resolve_persisted_cumulative(
        self,
        execution: ExecutionUpdate,
        fill: ExecutionData,
        client_order_id: str,
        pending: PendingOrderState,
    ) -> float:
        """Resolve the venue-true cumulative to persist on the order row.

        Cum-carrying frames persist the venue's own cumulative
        (``fill.size``). DELTA-ONLY frames (futures: no ``cum_qty``)
        fabricate ``fill.size`` from the PUBLISHED watermark, which
        lags venue truth after a publish failure — two distinct 0.5
        fills straddling a failed publish would both read as 0.5. For
        those frames the durable additive truth is recomputed from the
        stable-identity ``fill_observed`` rows deduplicated by the
        CANONICAL replay rule (:meth:`TradeService.dedup_fill_events`
        — exec_id OR trade_id, id-less fallback key, first row wins),
        falling back to the fabricated value when the durable plane is
        unreadable.

        Args:
            execution: The raw venue frame.
            fill: The built execution payload.
            client_order_id: Order correlation id.
            pending: Tracked order state (stable-identity scope source).

        Returns:
            The cumulative filled size to persist.
        """
        if execution.cum_qty is not None:
            return fill.size
        if self.repository is None:
            return fill.size
        try:
            exchange_name = self._get_exchange_name()
            rows = await self.repository.get_fill_venue_events_for_order_identity(
                client_order_id,
                self.wallet_public_id,
                pending.request.mode,
                exchange_name,
                OrderIdentityScope(
                    exchange=exchange_name,
                    instrument=pending.request.instrument,
                    mode=pending.request.mode,
                    wallet_public_id=pending.request.wallet_public_id or self.wallet_public_id,
                    exchange_order_id=pending.exchange_order_id,
                    instrument_public_id=pending.instrument_public_id,
                    order_public_id=pending.order_public_id,
                ),
            )
        except Exception as e:
            logger.warning(
                f"Durable fill rows unreadable for {client_order_id}: {e}; "
                "persisting the published-anchored cumulative"
            )
            return fill.size
        deduped = TradeService.dedup_fill_events(rows)
        additive = sum(row["fill_size"] or 0.0 for row in deduped)
        return max(fill.size, additive)

    def _remove_filled_order(
        self,
        order_terminal: bool,
        client_order_id: str,
        exchange_order_id: str,
        exchange_name: OrderExchange,
    ) -> None:
        """Drop tracking maps only when the fill affirmatively closed the order.

        Keyed on the persist-side terminal decision
        (:meth:`_persist_correlated_fill`), not on a bare ``FILLED`` verdict, so
        a ``FILLED``-labelled frame that did not actually close the order (a
        resting-order acknowledgement, a short-cumulative fill) keeps in-memory
        tracking alive to correlate the real fills still to come — preventing
        the orphaned-fill loss the pre-fix drop caused.

        Args:
            order_terminal: Whether the fill closed the order row.
            client_order_id: Order correlation id.
            exchange_order_id: Venue-assigned order id.
            exchange_name: Exchange name for logging.
        """
        if order_terminal:
            self._forget_pending_order(client_order_id)
            self.client_by_exchange.pop(exchange_order_id, None)
            logger.info(f"[{exchange_name}] Order {client_order_id} filled, removed from pending")

    async def _publish_order_status(
        self,
        order: OrderRequestData,
        status: OrderEventType,
        exchange_order_id: str | None = None,
        *,
        reason: str | None = None,
    ) -> bool:
        """Publish order status event to the ZMQ topic.

        The status value is used both as the topic suffix and the payload
        status field, ensuring consistency between routing and content.

        Args:
            order: Order request data containing order details.
            status: Event type for topic suffix and payload status field.
            exchange_order_id: Exchange-assigned order ID (if known).
            reason: Optional machine-readable disposition detail carried
                in ``OrderData.reason`` (the schema field exists and was
                never populated; e.g. ``circuit_breaker_open`` lets
                consumers distinguish an infra refusal from a venue
                rejection without a wire-contract change).

        Returns:
            True when the event was handed to the publisher without
            error; False when the publisher is unavailable or the send
            raised. Callers of safety-critical statuses (UNKNOWN) must
            check this — a swallowed publish failure would
            leave the engine unaware that its in-flight guard must hold.
        """
        if not self.msg_publisher or not self.running:
            return False
        exchange_name = self._get_exchange_name()
        now = datetime.now(UTC)
        try:
            topic = order_event_topic(exchange_name, order.instrument, status)
            order_status = OrderData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(topic),
                exchange_order_id=exchange_order_id,
                client_order_id=order.client_order_id,
                instrument=order.instrument,
                exchange=exchange_name,
                mode=order.mode,
                side=order.side,
                status=status,
                reason=reason,
                order_type=order.order_type,
                size=order.quantity,
                filled_size=0.0,
                price=order.price,
                created_at=order.timestamp,
                leverage=order.leverage,
                reduce_only=order.reduce_only,
                post_only=order.post_only,
                wallet_public_id=order.wallet_public_id,
                operator_public_id=order.operator_public_id,
                user_public_id=order.user_public_id,
            )
            await self.msg_publisher.send(topic, order_status)
            logger.info(
                f"[{exchange_name}] Published order event: {order.client_order_id} - {status}"
            )
            return True
        except Exception as e:
            logger.error(f"[{exchange_name}] Error publishing order event: {e}")
            return False

    def _compute_heartbeat_status(self) -> tuple[HealthStatusEnum, int, list[str]]:
        """Derive honest heartbeat status from the supervised-loop seams.

        Replaces the hardcoded HEALTHY that kept reporting green while
        sibling loops were dead or dying. Status comes from CURRENT,
        self-clearing conditions only — lifetime counters
        (``_task_restarts``) go to meta forensics, never into status,
        because they cannot distinguish "dying now" from "died once
        yesterday". Evaluated ERROR-first:

        A streak counts as ACTIVE only while its last death is younger
        than ``_EXEC_STREAM_HEALTHY_RUNTIME_S`` — the supervisors clear
        their streak dicts only at the NEXT death, so without this
        freshness filter a loop that died once and then self-healed
        would silently age into a false ERROR page at the streak
        threshold.

        - ERROR: any active death streak older than ``_HB_STREAK_ERROR_S``
          (pages well before the 1500s escalation ceiling), or the recon
          progress clock older than ``_HB_RECON_ERROR_S`` — recon swallows
          its per-cycle failures by design, so it can fail forever without
          dying; only the progress clock sees that.
        The order handler additionally exposes an IN-FLIGHT clock: a
        command wedged inside its processing never dies and never
        progresses — only the age of the current command shows it
        (WARNING at ``_HB_INFLIGHT_WARN_S``, ERROR at
        ``_HB_INFLIGHT_ERROR_S``).

        - WARNING: >= ``_HB_DEATHS_WARN`` deaths within one active streak
          (a single clean respawn stays HEALTHY — that is the supervisor
          working, not a page), recon progress older than
          ``_HB_RECON_WARN_S``, a non-empty unhealed accept-event backlog,
          parked ambiguous submits awaiting venue verification, or an order
          whose fill recovery is blocked.

        ``lag_ms`` is the recon progress age — honest data-staleness
        semantics mirroring publisher heartbeats.

        Returns:
            Tuple of (status, lag_ms, human-readable reasons).
        """
        now = time.monotonic()
        recon_age = now - self._task_last_pass.get("reconciliation", now)
        inflight_started = self._order_inflight_started
        inflight_age = now - inflight_started if inflight_started is not None else 0.0
        active_streaks = self._active_heartbeat_streaks(now)
        reasons = self._heartbeat_error_reasons(now, recon_age, inflight_age, active_streaks)
        status = HealthStatusEnum.ERROR if reasons else HealthStatusEnum.HEALTHY
        if status is not HealthStatusEnum.ERROR:
            reasons = self._heartbeat_warning_reasons(recon_age, inflight_age, active_streaks)
            if reasons:
                status = HealthStatusEnum.WARNING
        return status, int(recon_age * 1000), reasons

    def _active_heartbeat_streaks(self, now: float) -> dict[str, float]:
        """Return death streaks still fresh enough to affect heartbeat status."""
        return {
            label: streak_start
            for label, streak_start in self._task_streak_started.items()
            if now - self._task_last_death.get(label, now) < _EXEC_STREAM_HEALTHY_RUNTIME_S
        }

    def _heartbeat_error_reasons(
        self,
        now: float,
        recon_age: float,
        inflight_age: float,
        active_streaks: dict[str, float],
    ) -> list[str]:
        """Build heartbeat ERROR reasons in priority order."""
        reasons: list[str] = []
        for label, streak_start in active_streaks.items():
            streak_age = now - streak_start
            if streak_age >= _HB_STREAK_ERROR_S:
                reasons.append(f"{label}: death streak {streak_age:.0f}s")
        if recon_age >= _HB_RECON_ERROR_S:
            reasons.append(f"reconciliation: no successful pass for {recon_age:.0f}s")
        if inflight_age >= _HB_INFLIGHT_ERROR_S:
            reasons.append(f"order command in flight for {inflight_age:.0f}s")
        return reasons

    def _heartbeat_warning_reasons(
        self,
        recon_age: float,
        inflight_age: float,
        active_streaks: dict[str, float],
    ) -> list[str]:
        """Build heartbeat WARNING reasons once no ERROR condition is active."""
        reasons: list[str] = []
        for label, deaths in self._task_deaths_in_streak.items():
            if label in active_streaks and deaths >= _HB_DEATHS_WARN:
                reasons.append(f"{label}: {deaths} deaths in active streak")
        if _HB_RECON_WARN_S <= recon_age < _HB_RECON_ERROR_S:
            reasons.append(f"reconciliation: pass age {recon_age:.0f}s")
        if _HB_INFLIGHT_WARN_S <= inflight_age < _HB_INFLIGHT_ERROR_S:
            reasons.append(f"order command in flight for {inflight_age:.0f}s")
        if self._unhealed_accept_events:
            reasons.append(f"unhealed accept events: {len(self._unhealed_accept_events)}")
        if self._unrecorded_order_terminals:
            reasons.append(f"unrecorded order terminals: {len(self._unrecorded_order_terminals)}")
        parked = self._parked_ambiguous_order_count()
        if parked:
            reasons.append(f"parked ambiguous orders: {parked}")
        reasons.extend(self._recovery_warning_reasons())
        blocked = self._blocked_fill_recovery_count()
        if blocked:
            reasons.append(f"fill recovery blocked orders: {blocked}")
        unresolved = sum(len(frames) for frames in self._unresolved_fill_frames.values())
        if unresolved:
            reasons.append(f"unresolved fill frames: {unresolved}")
        return reasons

    def _recovery_warning_reasons(self) -> list[str]:
        """Report startup recovery that is still retrying or needs operator review."""
        reasons: list[str] = []
        if self._spot_restore_ids is None or self._native_restore_ids is None:
            reasons.append("order recovery retries pending: startup")
        else:
            retrying = len(self._spot_restore_ids) + len(self._native_restore_ids)
            if retrying:
                reasons.append(f"order recovery retries pending: {retrying}")
        if self._terminal_recovery_review:
            reasons.append(f"order recovery needs review: {len(self._terminal_recovery_review)}")
        return reasons

    def _blocked_fill_recovery_count(self) -> int:
        """Count orders whose published fills recovery could not prove by exec id."""
        return sum(
            1 for entry in self.pending_orders.values() if entry.recovery_blocked is not None
        )

    def _parked_ambiguous_order_count(self) -> int:
        """Count parked ambiguous submits awaiting venue verification."""
        return sum(
            1
            for entry in self.pending_orders.values()
            if not entry.exchange_order_id and entry.submit_ambiguous
        )

    async def _heartbeat_loop(self) -> None:
        """Periodically publish heartbeat messages and cleanup orphans.

        Status, lag and forensics come from
        :meth:`_compute_heartbeat_status`, wrapped so a crashing
        computation can NEVER kill the loop (that would be heartbeat
        absence) and never reports false HEALTHY — it degrades to WARNING
        with the failure in ``status_reasons``.
        """
        exchange_name = self._get_exchange_name()
        while self.running:
            await asyncio.sleep(self.settings.zmq_heartbeat_interval_ms / 1000.0)
            if not self.running:
                break
            self._cleanup_expired_orphans()
            try:
                status, lag_ms, reasons = self._compute_heartbeat_status()
            except Exception as exc:
                status = HealthStatusEnum.WARNING
                lag_ms = 0
                reasons = [f"status_computation_failed: {exc!r}"]
                logger.error(f"[{exchange_name}] Heartbeat status computation failed: {exc!r}")
            await self._send_heartbeat(status, lag_ms, reasons)

    async def _send_heartbeat(
        self,
        status: HealthStatusEnum,
        lag_ms: int,
        reasons: list[str],
        start_report: JsonObject | None = None,
    ) -> None:
        """Build one heartbeat of this executor and publish it.

        When ``self.wallet_public_id`` is
        populated, the heartbeat topic gains a 5th ``{wallet_short}``
        segment so per-wallet executor instances publish on distinct
        topics (``system.heartbeats.executor.{exchange}.{wallet_short}``).
        The legacy 4-segment format still fires for template-mode
        executors with empty ``wallet_public_id`` (test fixtures that
        have not migrated to the per-wallet path).

        Args:
            status: Status to report.
            lag_ms: Age of the last progress in milliseconds.
            reasons: Human-readable reasons for the status.
            start_report: Fields that an unfinished start adds or replaces.
        """
        exchange_name = self._get_exchange_name()
        wallet_short = compute_wallet_short(self.wallet_public_id) if self.wallet_public_id else ""
        component = (
            f"executor.{exchange_name}.{wallet_short}"
            if wallet_short
            else f"executor.{exchange_name}"
        )
        self.heartbeat_seq += 1
        hb_topic = heartbeat_topic("executor", exchange_name, wallet_short=wallet_short)
        meta: JsonObject = {
            "running": self.running,
            "exchange": exchange_name,
            "wallet_public_id": self.wallet_public_id,
            "broker_xsub": self.settings.zmq_broker_xsub,
            "broker_xpub": self.settings.zmq_broker_xpub,
            "status_reasons": cast("list[JsonValue]", list(reasons)),
            "venue_recon_failure_count": self._venue_recon_failure_count,
            "venue_rest_reachable": self._venue_recon_failure_count == 0,
            "venue_health_halt_recommended": (
                self._venue_recon_failure_count >= _VENUE_RECON_FAILURE_HALT_THRESHOLD
            ),
            "venue_health_recovered": (
                self._venue_recon_success_streak >= _VENUE_RECON_RECOVERY_THRESHOLD
            ),
            "last_venue_recon_error": self._last_venue_recon_error,
            "task_restarts": cast("dict[str, JsonValue]", dict(self._task_restarts)),
            "exec_stream_restarts": self._exec_stream_restarts,
            "unhealed_accept_events": len(self._unhealed_accept_events),
            "unrecorded_order_terminals": len(self._unrecorded_order_terminals),
            "unrecorded_order_terminal_drop_count": self.unrecorded_order_terminal_drop_count,
            "requested_cancel_terminal_held_count": self.requested_cancel_terminal_held_count,
            "parked_unknown": self._parked_ambiguous_order_count(),
            "pending_orders": len(self.pending_orders),
            "orphaned_executions": len(self.orphaned_executions),
        }
        hb_msg = HeartbeatData(
            public_id=str(uuid7()),
            timestamp=datetime.now(UTC),
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(hb_topic),
            component=component,
            sequence=self.heartbeat_seq,
            status=status,
            lag_ms=lag_ms,
            meta=meta | (start_report or {}),
        )
        await self._publish_heartbeat(hb_topic, hb_msg)

    @contextlib.asynccontextmanager
    async def _overdue_start_reports(self) -> AsyncIterator[None]:
        """Report a start that takes too long, from its connection to its end."""
        reports = asyncio.create_task(
            self._patient_start.report_when_overdue(self._report_overdue_start)
        )
        try:
            yield
        finally:
            reports.cancel()
            await asyncio.gather(reports, return_exceptions=True)

    async def _report_overdue_start(self) -> float:
        """Send a heartbeat with an error, because the start isn't finished.

        The trader holds back new orders of this wallet from now on. It lets them through
        again only when the running executor has reconciled with the venue more than once.

        Returns:
            Seconds until the next heartbeat.
        """
        reason = f"{self._patient_start.describe()}{self.UNFINISHED_START_RISK}"
        await self._send_heartbeat(
            HealthStatusEnum.ERROR,
            int(self._patient_start.age_s * 1000),
            [reason],
            {
                DEGRADED_CODE_META_KEY: DEGRADED_START_UNFINISHED,
                DEGRADED_REASON_META_KEY: reason,
                "venue_rest_reachable": False,
                "venue_health_halt_recommended": True,
                "venue_health_recovered": False,
            },
        )
        return self.settings.zmq_heartbeat_interval_ms / 1000.0

    async def _publish_heartbeat(self, topic: str, message: HeartbeatData) -> None:
        """Send a complete heartbeat message to ZMQ.

        An executor that doesn't run sends one only if its start is overdue.

        Args:
            topic: Heartbeat ZMQ topic string.
            message: Complete HeartbeatData with provenance set.
        """
        if not self.msg_publisher or not (self.running or self._patient_start.is_overdue):
            return
        try:
            await self.msg_publisher.send(topic, message)
        except Exception as e:
            logger.error(f"Error publishing heartbeat: {e}")

    def _handle_symbol_alias_update(self, payload: str) -> None:
        """Handle symbol alias cache invalidation message.

        Args:
            payload: JSON payload string from ZMQ message.
        """
        exchange_name = self._get_exchange_name()
        try:
            SymbolAliasUpdateData.from_json(payload)
            logger.info(f"[{exchange_name}] Received symbol alias cache invalidation")
            SymbolMapperService.get_instance().trigger_cache_invalidation(fail_fast=False)
            logger.debug(f"[{exchange_name}] Symbol alias cache invalidated successfully")
        except Exception as e:
            logger.error(f"[{exchange_name}] Error handling symbol alias update: {e}")

    async def _handle_settings_update(self, payload: str) -> None:
        """Re-read a setting that was changed or deleted elsewhere in the system.

        Args:
            payload: JSON payload string from ZMQ message.
        """
        exchange_name = self._get_exchange_name()
        try:
            envelope = SettingChangedData.from_json(payload)
            settings_service = SettingsService.get_instance()
            if settings_service:
                await settings_service.refresh_key(envelope.key)
                logger.info(f"[{exchange_name}] Setting {envelope.key} refreshed via ZMQ event")
        except Exception as e:
            logger.error(f"[{exchange_name}] Error handling settings update: {e}")

    def get_health(self) -> HealthStatus:
        """Report an error while the start takes longer than a minute.

        Returns:
            HealthStatus string. What goes wrong in a running executor is in its heartbeat.
        """
        if self._patient_start.is_overdue:
            return HealthStatusEnum.ERROR
        return HealthStatusEnum.HEALTHY

    def get_status(self) -> dict[str, Any]:
        """Return the current status of the executor service.

        Returns:
            Dictionary containing running state and connection info.
        """
        return {
            "running": self.running,
            "exchange": self._get_exchange_name(),
            "broker_xsub": self.settings.zmq_broker_xsub,
            "broker_xpub": self.settings.zmq_broker_xpub,
            "heartbeat_seq": self.heartbeat_seq,
        }
