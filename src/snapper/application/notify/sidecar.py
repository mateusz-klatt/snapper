"""``NotifySidecar`` — ZMQ ``alerts.`` consumer with APNs fanout and outbox retry.

The sidecar owns three co-routines: the ZMQ receive loop, the startup
outbox drain, and a background retry loop that wakes every 30s and
picks up queued deliveries whose ``next_attempt_at`` has arrived.

Flow per received ``alerts.`` message:

1. Parse bus payload via ``parse_message`` -> ``AlertEventData``.
2. Cross-check the topic's ``user_public_id`` segment vs. the
   payload's ``user_public_id`` — mismatch is a producer bug and
   drops the message with a warning (never sends to a token owned
   by a different user).
3. Resolve eligible devices and capture their delivery scope.
4. Commit the SCD2 history event and every queued delivery together.
   A duplicate safety page wins no claim and queues no second push.
   Publish the committed alert to web listeners.
5. Immediately attempt to send each queued row (happy path). Any
   non-terminal response (``throttled`` / ``server_error``) leaves
   the row ``queued`` and schedules a retry via ``next_attempt_at``.

Within one sidecar, live fan-out and queued retries skip a delivery while
its admission, send or outcome write is in progress. Other sidecars have
independent clients and can still attempt the same delivery.

Retry semantics (attempt-number-before-attempt rule): every live
fan-out attempt bumps ``attempt_count`` *before* the APNs call via
``begin_delivery_attempt``, and every queued APNs retry/drain attempt
verifies device/routing admission and commits ``attempt_count`` in one
guarded repository transaction via ``admit_and_charge_apns_delivery``. A
crash after this commit leaves the counter charged; the next retry
allocates a new attempt number. Retry scheduling preserves the counter
and refuses results from an older attempt. Terminal outcomes use the
``mark_delivery_*`` close-and-insert methods. These database transitions
do not provide exclusive or exactly-once APNs delivery.
"""

import asyncio
import contextlib
import json
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from enum import Enum
from functools import partial
from itertools import count
from typing import Final
from uuid import NAMESPACE_URL
from uuid import UUID
from uuid import uuid5
from uuid import uuid7

from loguru import logger
from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError

from snapper.application.notify.apns_client import ApnsClientPool
from snapper.application.notify.apns_client import ApnsDeliveryOptions
from snapper.application.notify.apns_client import ApnsSendResult
from snapper.application.notify.apns_client import is_network_delivery_error
from snapper.application.notify.fcm_client import FcmClient
from snapper.application.notify.fcm_delivery import FcmDeliveryService
from snapper.application.notify.futures_keeper_paging import FuturesKeeperPagingScanner
from snapper.application.notify.live_halt_paging import LIVE_HALT_ALERT_TYPE
from snapper.application.notify.live_halt_paging import LiveHaltPagingScanner
from snapper.application.notify.live_loss_paging import LiveLossPagingScanner
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.live_wallet_paging import LiveWalletSafetyPage
from snapper.application.notify.live_wallet_paging import build_wallet_safety_alert_rows
from snapper.application.notify.margin_residual_paging import MARGIN_RESIDUAL_INCIDENT_TOPIC
from snapper.application.notify.margin_residual_paging import MarginResidualIncidentPage
from snapper.application.notify.margin_residual_paging import MarginResidualPagingScanner
from snapper.application.notify.margin_residual_paging import (
    build_margin_residual_incident_alert_rows,
)
from snapper.application.notify.portfolio_drift_paging import PORTFOLIO_DRIFT_ALERT_TYPE
from snapper.application.notify.portfolio_drift_recovery import PortfolioDriftRecoveryScanner
from snapper.application.notify.push_beta import PushBetaConfig
from snapper.application.notify.recovery_refusal_paging import RECOVERY_REFUSAL_PAGE_PREFIX
from snapper.application.notify.recovery_refusal_paging import RECOVERY_REFUSAL_TOPIC
from snapper.application.notify.recovery_refusal_paging import RecoveryRefusalPage
from snapper.application.notify.recovery_refusal_paging import build_recovery_refusal_alert_rows
from snapper.application.notify.retry_schedule import RetryScheduleUpdate
from snapper.application.notify.retry_schedule import persist_retry_schedule
from snapper.application.notify.routing import allows_device_alert
from snapper.application.notify.routing import route_alert_to_devices
from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.base import RuleRegistry
from snapper.application.notify.rules.dedup import FULL_FILL_COMMAND_PREFIX
from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_LISTING_DEDUP_PREFIX
from snapper.application.notify.rules.registry_factory import load_default_registry
from snapper.application.notify.scope_revalidation import ScopeRevalidator
from snapper.application.notify.silent_strategy_paging import SilentStrategyPagingScanner
from snapper.application.notify.stop_ended_paging import STOP_ENDED_KEY_PREFIX
from snapper.application.notify.stop_ended_paging import StopEndedPagingScanner
from snapper.application.notify.unmatched_fill_paging import UNMATCHED_FILL_TOPIC
from snapper.application.notify.unmatched_fill_paging import UnmatchedFillPage
from snapper.application.notify.unmatched_fill_paging import build_unmatched_fill_alert_rows
from snapper.application.process_manager.models import RegisterableProcess
from snapper.core.json_types import JsonObject
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.database_outage import database_outage_boundary
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertDeliveryAttemptCancelWrite
from snapper.data.repository_types import AlertDeliveryAttemptUnregisterWrite
from snapper.data.repository_types import AlertDeliveryInsertRow
from snapper.data.repository_types import AlertDeliveryRow
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import AlertEventRow
from snapper.data.repository_types import ApnsAdmissionContext
from snapper.data.repository_types import ApnsAdmissionRefusal
from snapper.data.repository_types import ApnsAdmissionRequest
from snapper.data.repository_types import NotificationDeviceRow
from snapper.i18n import catalog
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import AlertEventData

_APNS_ID_NAMESPACE: Final[UUID] = uuid5(NAMESPACE_URL, "snapper:apns-delivery:v1")
_RETRY_LOOP_INTERVAL_S = 30.0
_RETRY_GIVE_UP_AFTER_ATTEMPTS = 3
_BACKOFF_BASE_S = 30.0
_BACKOFF_CAP_S = 300.0
_NETWORK_BACKOFF_CAP_S = 900.0
_DEFAULT_DELIVERY_TTL = timedelta(hours=6)
_MAX_OUTAGE_EXPEDITE_IDS = 256
_APNS_SEND_TIMEOUT_S = 30.0
_MAX_ERROR_REASON_LEN = 200
_DISPATCH_OUTAGE_RETRY_DELAYS_S: Final[tuple[float, ...]] = (
    0.5,
    1.0,
    2.0,
    4.0,
    8.0,
    15.0,
    15.0,
    15.0,
)
_THROTTLED_RETRY_DEFAULT_S = 60.0
_ZMQ_STREAM = "sidecar.notify"


class _PersistStatus(Enum):
    """Non-insert outcomes distinguishing durable commit from exhausted retries."""

    ALREADY_COMMITTED = "already_committed"
    EXHAUSTED = "exhausted"


@dataclass(frozen=True, slots=True)
class _DeliveryTarget:
    """Immutable context for one live-routed or admitted APNs delivery attempt."""

    delivery_public_id: str
    device: NotificationDeviceRow
    event: AlertEventRow
    user_language: str | None = None
    expires_at: datetime | None = None
    created_at: datetime | None = None
    prior_error_reason: str | None = None


@dataclass(frozen=True, slots=True)
class _QueuedDeliveryTarget:
    """Immutable context for one queued APNs delivery awaiting atomic admission."""

    delivery_public_id: str
    user_public_id: str
    device_public_id: str
    event: AlertEventRow
    user_language: str | None = None
    expires_at: datetime | None = None
    created_at: datetime | None = None
    prior_error_reason: str | None = None


@dataclass(frozen=True, slots=True)
class _OutageDelay:
    """The committed attempt, expiry and network outcome that delayed a delivery."""

    attempt_count: int
    deadline: datetime
    observed_at: datetime
    outcome_sequence: int


@dataclass(slots=True)
class _OutageWindow:
    """One APNs environment's observed outage and bounded recovery backlog."""

    started_at: datetime
    start_sequence: int
    delayed: dict[str, _OutageDelay] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _PrefetchedBatchCaches:
    """Bulk-loaded event and language lookups for one drain or retry batch."""

    events: dict[str, AlertEventRow]
    languages: dict[str, str | None]


def _is_pg_serialization_failure(exc: BaseException) -> bool:
    """Return whether ``exc`` is a PostgreSQL SQLSTATE 40001 serialization failure."""
    if not isinstance(exc, DBAPIError):
        return False
    orig = exc.orig
    if orig is None:
        return False
    if getattr(orig, "sqlstate", None) == "40001" or getattr(orig, "pgcode", None) == "40001":
        return True
    return type(orig).__name__ == "SerializationError"


def _format_exception_reason(exc: BaseException) -> str:
    """Format a bounded persistence reason from a raised send exception.

    Args:
        exc: Exception caught around ``ApnsClientPool.send``.

    Returns:
        Truncated ``exception: <Type>[: <msg>]`` string fitting ``VARCHAR(200)``.
    """
    detail = str(exc)
    raw = (
        f"exception: {type(exc).__name__}: {detail}"
        if detail
        else f"exception: {type(exc).__name__}"
    )
    return raw[:_MAX_ERROR_REASON_LEN]


def _expired_error_reason(prior_reason: str | None) -> str:
    """Build a bounded terminal reason when a delivery exceeds its outage TTL.

    Args:
        prior_reason: Last recorded error reason before expiry, if any.

    Returns:
        Clear expiry reason fitting ``AlertDelivery.error_reason`` (200 chars).
    """
    if prior_reason:
        return f"expired during outage: {prior_reason}"[:_MAX_ERROR_REASON_LEN]
    return "expired during outage"


def _deadline_for_delivery_row(row: AlertDeliveryRow) -> datetime:
    """Resolve the effective outage TTL deadline for one queued delivery row.

    Args:
        row: Queued ``AlertDeliveryRow`` snapshot.

    Returns:
        ``expires_at`` when populated, else ``created_at + _DEFAULT_DELIVERY_TTL``.
    """
    explicit_expiry = row.get("expires_at")
    if explicit_expiry is not None:
        return explicit_expiry
    return row["created_at"] + _DEFAULT_DELIVERY_TTL


def _is_drain_eligible(row: AlertDeliveryRow, now: datetime) -> bool:
    """Return whether startup drain should evaluate ``row`` at ``now``.

    Honours persisted ``next_attempt_at`` backoff for rows still within their
    outage TTL while admitting rows whose TTL already expired so cleanup runs
    independently of sender availability.
    """
    next_attempt = row.get("next_attempt_at")
    if next_attempt is None or next_attempt <= now:
        return True
    return now >= _deadline_for_delivery_row(row)


def _backoff_seconds(attempt_number: int, *, cap_s: float = _BACKOFF_CAP_S) -> float:
    """Compute the exponential backoff for the N-th attempt.

    Schedule: ``min(30s * 2^(N-1), cap_s)``.
    With default ``cap_s=300s``: N=1 -> 30s, N=2 -> 60s, N=3 -> 120s, capped
    at 300s. Network-outage retries pass ``cap_s=900s`` (15 min).

    Args:
        attempt_number: 1-based attempt number that just returned a
            non-terminal error (retryable server_error / throttled / network).
        cap_s: Maximum backoff delay in seconds.

    Returns:
        Backoff duration in seconds (float).
    """
    exp = max(attempt_number - 1, 0)
    scaled: float = _BACKOFF_BASE_S * (2**exp)
    return min(scaled, cap_s)


def describe_sidecar_task[T](task: asyncio.Task[T] | None) -> str:
    """Summarize one asyncio task state and frame locations without exception payloads.

    Args:
        task: Owned worker, cleanup, or scanner task, or ``None`` when absent.

    Returns:
        Redacted lifecycle summary naming status, exception class, or top frames.
    """
    if task is None:
        return "none"
    if task.cancelled():
        return "cancelled"
    if task.done():
        failure = task.exception()
        return "completed" if failure is None else f"failed:{type(failure).__name__}"
    stack = ">".join(
        f"{frame.f_code.co_name}:{frame.f_lineno}" for frame in task.get_stack(limit=3)
    )
    return f"pending[{stack}]"


def _describe_scanner_state(scanner: object) -> str:
    """Summarize a scanner's owned loop task without exposing internal payloads."""
    loop_task = getattr(scanner, "_loop_task", None)
    if isinstance(loop_task, asyncio.Task):
        return describe_sidecar_task(loop_task)
    return "idle"


class NotifySidecar(RegisterableProcess):
    """ZMQ ``alerts.`` consumer + APNs fanout + outbox retry loop.

    Wires ``ValidatedSubscriber`` (bus receive), ``Repository`` (SCD2
    outbox) and ``ApnsClientPool`` (HTTP/2 sends) into a single
    long-running process. Instantiable from the
    ``snapper notify`` CLI subcommand.

    Attributes:
        _subscriber: Validated ZMQ SUB socket subscribed to
            ``alerts.`` prefix.
        _repo: Repository for SCD2 reads/writes on the five iOS-push
            tables.
        _apns: APNs client pool (sandbox + prod, keyed by device env).
        _apns_topic: APNs topic header — the app bundle id.
        _tracker: Sequence tracker for provenance on sidecar-minted
            rows.
        _stop_event: Set by ``stop()`` to tear down the main loop.
        _retry_task: Background retry loop (started in ``start``).
    """

    def __init__(
        self,
        subscriber: ValidatedSubscriber,
        repo: Repository,
        apns: ApnsClientPool | None,
        apns_topic: str,
        tracker: SequenceTracker,
        publisher: MessagePublisher,
        registry: RuleRegistry | None = None,
        scope_revalidator: ScopeRevalidator | None = None,
        push_beta_provider: Callable[[], PushBetaConfig] | None = None,
        portfolio_drift_recovery_scanner: PortfolioDriftRecoveryScanner | None = None,
    ) -> None:
        """Wire the sidecar with its collaborators + rule registry.

        Args:
            subscriber: Pre-configured validated ZMQ SUB socket.
            repo: Repository instance.
            apns: Ready ``ApnsClientPool``.
            apns_topic: APNs topic header (= bundle id, e.g.
                ``ie.klatt.snapper``). Propagated to every
                ``ApnsClientPool.send`` call — isolating the sidecar
                from the config-loader at send time.
            tracker: ``SequenceTracker`` used to stamp provenance on
                every ``alert_events`` / ``alert_deliveries`` row
                the sidecar writes.
            publisher: ``MessagePublisher`` used to fan out one
                ``AlertEventData`` frame per persisted alert onto the
                ZMQ bus topic ``alerts.{user_public_id}.{alert_type}``.
                Powers the web live-refresh path: the bridge
                forwards the frame to subscribed WebSocket clients
                with per-user scope enforcement (mirrors REST
                ``/api/alerts/history`` scoping). Publish happens
                BEFORE APNs fanout so web clients see updates in
                <50ms; APNs round-trip is the slower path.
            registry: Alert rule registry — defaults to
                ``load_default_registry()``. Injected for tests that want a
                narrower rule set.
            scope_revalidator: Scope-revocation helper — defaults to
                a fresh ``ScopeRevalidator`` seeded with the shared
                ``SequenceTracker`` so provenance on cancel writes is
                consistent with the rest of the sidecar's SCD2 writes.
            push_beta_provider: Callable returning the current
                ``PushBetaConfig`` rollout gate. ``None`` (the
                default) is treated as "gate disabled" so legacy /
                test call sites that pre-date the gate behave as
                before. The CLI wire-up resolves the callable to a
                ``SettingsService.get_setting`` read so the gate
                honours live admin POSTs to
                ``/api/settings/push-beta/users``.
            portfolio_drift_recovery_scanner: Scanner override for tests.
                ``None`` builds the production scanner over this sidecar's
                normal persistence and fanout sink.
        """
        self._subscriber = subscriber
        self._repo = repo
        self._android: FcmDeliveryService | None = None
        self._apns = apns
        self._apns_in_flight: set[str] = set()
        self._apns_topic = apns_topic
        self._tracker = tracker
        self._publisher = publisher
        self._stop_event = asyncio.Event()
        self._retry_task: asyncio.Task[None] | None = None
        self._cleanup_task: asyncio.Task[BaseException | None] | None = None
        self._workers: list[asyncio.Task[None] | asyncio.Task[bool]] = []
        self._running = False
        self._cleanup_complete = False
        self._registry = registry or load_default_registry()
        self._scope_revalidator = scope_revalidator or ScopeRevalidator(tracker=tracker)
        self._push_beta_provider = push_beta_provider
        self._clock: Callable[[], datetime] = lambda: datetime.now(UTC)
        self._apns_outcome_sequence = count()
        self._outage_windows: dict[str, _OutageWindow] = {}
        self._outage_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._portfolio_drift_recovery_scanner = (
            portfolio_drift_recovery_scanner
            if portfolio_drift_recovery_scanner is not None
            else PortfolioDriftRecoveryScanner(
                repo=repo,
                emit_alert_row=self._persist_and_fanout_row,
            )
        )
        self._live_halt_paging_scanner = LiveHaltPagingScanner(
            repo=repo, emit_alert_row=self._persist_and_fanout_row
        )
        self._live_loss_paging_scanner = LiveLossPagingScanner(
            repo=repo, emit_alert_row=self._persist_and_fanout_row
        )
        self._futures_keeper_paging_scanner = FuturesKeeperPagingScanner(
            repo=repo, emit_alert_row=self._persist_and_fanout_row
        )
        self._stop_ended_paging_scanner = StopEndedPagingScanner(
            repo=repo, emit_alert_row=self._persist_and_fanout_row
        )
        self._silent_strategy_paging_scanner = SilentStrategyPagingScanner(
            repo=repo, emit_alert_row=self._persist_and_fanout_row
        )
        self._margin_residual_paging_scanner = MarginResidualPagingScanner(
            repo=repo, emit_alert_row=self._persist_margin_residual_alert
        )

    def configure_android(self, sender: FcmClient) -> None:
        """Attach an independently configured sender while preserving APNs defaults.

        Args:
            sender: Validated sender for one immutable Android project configuration.
        """
        self._android = FcmDeliveryService(
            self._repo, sender, self._tracker, self._scope_revalidator
        )
        self._android.push_beta_provider = self._push_beta_provider

    async def start(self) -> None:
        """Own startup, supervised workers and awaited teardown.

        Drain the outbox, start recovery, then supervise receive, retry and
        stop together. Retry failure wins over simultaneous receive failure
        or normal stop. Every exit awaits owned workers and scanner cleanup
        without replacing the original failure or external cancellation.
        """
        if self._stop_event.is_set():
            return
        self._running = True
        primary: BaseException | None = None
        try:
            for prefix in self._registry.all_subscribe_prefixes():
                self._subscriber.subscribe(prefix)
            self._subscriber.subscribe("admin.scope_revoked")
            self._subscriber.subscribe("admin.user_deactivated")
            self._subscriber.subscribe("admin.membership_revoked")
            self._subscriber.subscribe(LIVE_WALLET_SAFETY_TOPIC)
            self._subscriber.subscribe(MARGIN_RESIDUAL_INCIDENT_TOPIC)
            self._subscriber.subscribe(RECOVERY_REFUSAL_TOPIC)
            self._subscriber.subscribe(UNMATCHED_FILL_TOPIC)
            await self._drain_outbox(self._clock())
            await self._live_halt_paging_scanner.start()
            await self._live_loss_paging_scanner.start()
            await self._futures_keeper_paging_scanner.start()
            await self._stop_ended_paging_scanner.start()
            await self._silent_strategy_paging_scanner.start()
            await self._margin_residual_paging_scanner.start()
            await self._portfolio_drift_recovery_scanner.start()
            await self._run_workers()
        except BaseException as exc:
            primary = exc
            raise
        finally:
            try:
                failure = await self._finish_run(primary)
                if primary is None and failure is not None:
                    raise failure
            finally:
                if primary is not None:
                    raise primary

    async def _run_workers(self) -> None:
        """Observe retry before receive when multiple workers finish together."""
        self._retry_task = asyncio.create_task(self._process_retry_queue_loop())
        self._workers.append(self._retry_task)
        receive_task = asyncio.create_task(self._receive_loop())
        self._workers.append(receive_task)
        stop_task = asyncio.create_task(self._stop_event.wait())
        self._workers.append(stop_task)
        await asyncio.wait(self._workers, return_when=asyncio.FIRST_COMPLETED)
        for task, name in ((self._retry_task, "retry"), (receive_task, "receive")):
            if task.done():
                task.result()
                if not self._stop_event.is_set():
                    raise RuntimeError(f"Notify sidecar {name} worker exited before stop")

    async def _receive_loop(self) -> None:
        """Receive and dispatch frames with one timestamp per received message."""
        while not self._stop_event.is_set():
            topic, payload = await self._subscriber.recv_multipart()
            if self._stop_event.is_set():
                return
            with self._silent_strategy_paging_scanner.handling(self._clock) as received_at:
                await self._dispatch(topic, payload, received_at)

    async def _join_cleanup(
        self, cleanup_task: asyncio.Task[BaseException | None]
    ) -> BaseException | None:
        """Join teardown and propagate the first observed cancellation.

        Each cancellation while teardown remains pending adds one stack frame;
        this handles ordinary repeated cancellation within Python's recursion limit.
        """
        try:
            return await asyncio.shield(cleanup_task)
        except asyncio.CancelledError as cancellation:
            try:
                if not cleanup_task.done():
                    await self._join_cleanup(cleanup_task)
            finally:
                raise cancellation

    async def _finish_run(self, primary: BaseException | None) -> BaseException | None:
        """Finish cleanup even when the owner is cancelled while awaiting it."""
        cleanup_task = asyncio.create_task(self._cleanup_workers(primary))
        self._cleanup_task = cleanup_task
        try:
            return await self._join_cleanup(cleanup_task)
        except asyncio.CancelledError as exc:
            failure = None if cleanup_task.cancelled() else cleanup_task.result()
            if failure is not None:
                self._retain_failure(primary if primary is not None else exc, failure, "cleanup")
            raise
        finally:
            self._running = False
            self._cleanup_complete = (
                cleanup_task.done()
                and not cleanup_task.cancelled()
                and cleanup_task.exception() is None
            )

    def diagnostic_state(self) -> str:
        """Capture worker, cleanup, and scanner states without sensitive payloads.

        Returns:
            Redacted snapshot suitable for startup or teardown timeout diagnostics.
        """
        workers = ",".join(describe_sidecar_task(task) for task in self._workers)
        scanners = (
            f"drift={_describe_scanner_state(self._portfolio_drift_recovery_scanner)},"
            f"halt={_describe_scanner_state(self._live_halt_paging_scanner)},"
            f"loss={_describe_scanner_state(self._live_loss_paging_scanner)},"
            f"keeper={_describe_scanner_state(self._futures_keeper_paging_scanner)},"
            f"stop={_describe_scanner_state(self._stop_ended_paging_scanner)},"
            f"silent={_describe_scanner_state(self._silent_strategy_paging_scanner)},"
            f"margin_residual={_describe_scanner_state(self._margin_residual_paging_scanner)}"
        )
        return (
            f"running={self._running} stop={self._stop_event.is_set()} "
            f"cleanup_complete={self._cleanup_complete} "
            f"cleanup={describe_sidecar_task(self._cleanup_task)} "
            f"workers={workers or 'none'} scanners={scanners}"
        )

    async def _cleanup_workers(self, primary: BaseException | None) -> BaseException | None:
        """Cancel and retrieve all workers, then always attempt scanner cleanup."""
        self._stop_event.set()
        for task in self._workers:
            if not task.done():
                task.cancel()
        results = await asyncio.gather(*self._workers, return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                primary = self._retain_failure(primary, result, "worker")
        scanner_results = await asyncio.gather(
            self._portfolio_drift_recovery_scanner.stop(),
            self._live_halt_paging_scanner.stop(),
            self._live_loss_paging_scanner.stop(),
            self._futures_keeper_paging_scanner.stop(),
            self._stop_ended_paging_scanner.stop(),
            self._silent_strategy_paging_scanner.stop(),
            self._margin_residual_paging_scanner.stop(),
            return_exceptions=True,
        )
        for scanner_failure in scanner_results:
            if isinstance(scanner_failure, BaseException):
                primary = self._retain_failure(primary, scanner_failure, "scanner")
        return primary

    @staticmethod
    def _retain_failure(
        primary: BaseException | None, failure: BaseException, stage: str
    ) -> BaseException:
        """Keep the first failure and report secondary failure types safely."""
        if primary is None:
            return failure
        if failure is not primary:
            logger.error(
                "sidecar: secondary cleanup failure stage={stage} type={error_type}",
                stage=stage,
                error_type=type(failure).__name__,
            )
        return primary

    async def stop(self) -> None:
        """Signal the owner to stop; completed owner teardown is idempotent.

        While start is active it owns and awaits all cleanup. Before start,
        stop the scanner once; a later start observes the stop event and
        creates no workers. Repeated CLI-finally calls cannot repeat a
        scanner failure already observed during teardown.
        """
        self._stop_event.set()
        if self._running or self._cleanup_complete:
            return
        try:
            await self._portfolio_drift_recovery_scanner.stop()
        finally:
            self._cleanup_complete = True

    async def _dispatch(self, topic: str, payload: bytes, now: datetime) -> None:
        """Route one received bus frame through the rule registry.

        Matches ``topic`` against the registry's longest-prefix
        dispatch, runs every matching rule's ``evaluate``, and persists
        + fans out each ``AlertEventInsertRow`` the rules produce.
        Rule exceptions are caught per-rule so a misbehaving rule
        does not poison the whole receive loop; the sidecar keeps
        consuming.

        Args:
            topic: ZMQ topic string the frame arrived on.
            payload: Raw JSON payload bytes.
            now: Entry-boundary timestamp (one ``now`` per received
                frame, reused for every SCD2 write performed while
                handling it).
        """
        if await self._dispatch_direct_topic(topic, payload, now):
            return
        self._silent_strategy_paging_scanner.observe(topic, payload, now)
        matching = self._registry.get_longest_match(topic)
        if not matching:
            return
        for rule in matching:
            try:
                alert_rows = await self._evaluate_rule_with_outage_retry(rule, topic, payload, now)
            except Exception as exc:
                logger.warning(
                    "sidecar: rule {rule} raised on topic={topic}: {err}",
                    rule=type(rule).__name__,
                    topic=topic,
                    err=exc,
                )
                continue
            if alert_rows is None:
                continue
            for alert_row in alert_rows:
                await self._persist_and_fanout_row(
                    alert_row,
                    now,
                    on_exhausted=partial(rule.on_alert_persist_exhausted, alert_row, now),
                )

    async def _dispatch_direct_topic(self, topic: str, payload: bytes, now: datetime) -> bool:
        """Handle internal paging topics that bypass rule-registry matching."""
        direct_handlers = {
            LIVE_WALLET_SAFETY_TOPIC: self._dispatch_wallet_safety,
            MARGIN_RESIDUAL_INCIDENT_TOPIC: self._dispatch_margin_residual_incident,
            RECOVERY_REFUSAL_TOPIC: self._dispatch_recovery_refusal,
            UNMATCHED_FILL_TOPIC: self._dispatch_unmatched_fill,
        }
        handler = direct_handlers.get(topic)
        if handler is not None:
            await handler(payload, now)
            return True
        return await self._dispatch_admin_revocation(topic, payload, now)

    async def _dispatch_wallet_safety(self, payload: bytes, now: datetime) -> None:
        """Route internal bus safety notices through normal persistence and fanout."""
        try:
            notice = LiveWalletSafetyPage.model_validate_json(payload)
        except ValidationError:
            logger.warning("Ignoring malformed live wallet safety page")
            return
        try:
            rows = await build_wallet_safety_alert_rows(self._repo, notice)
        except Exception as exc:
            logger.warning(
                "Could not resolve live wallet safety recipients: {}", type(exc).__name__
            )
            return
        for row in rows:
            try:
                await self._persist_and_fanout_row(row, now)
            except Exception as exc:
                logger.warning("Could not handle live wallet safety page: {}", type(exc).__name__)

    async def _dispatch_margin_residual_incident(self, payload: bytes, now: datetime) -> None:
        """Page wallet owners when a below-minimum margin close cannot proceed safely."""
        try:
            page = MarginResidualIncidentPage.model_validate_json(payload)
            rows = await build_margin_residual_incident_alert_rows(self._repo, page, now)
        except Exception as exc:
            logger.warning("Could not read a margin residual incident: {}", type(exc).__name__)
            return
        for row in rows:
            try:
                await self._persist_and_fanout_row(row, now)
            except Exception as exc:
                logger.warning("Could not page a margin residual incident: {}", type(exc).__name__)

    async def _dispatch_recovery_refusal(self, payload: bytes, now: datetime) -> None:
        """Page a refusal once per user; the trader's next notice retries a failure."""
        try:
            page = RecoveryRefusalPage.model_validate_json(payload)
            rows = await build_recovery_refusal_alert_rows(self._repo, page, now)
        except Exception as exc:
            logger.warning("Could not read a recovery refusal: {}", type(exc).__name__)
            return
        for row in rows:
            try:
                await self._persist_and_fanout_row(row, now)
            except Exception as exc:
                logger.warning("Could not page a recovery refusal: {}", type(exc).__name__)

    async def _dispatch_unmatched_fill(self, payload: bytes, now: datetime) -> None:
        """Page a dropped fill once per user; the executor's next copy retries a failure."""
        try:
            page = UnmatchedFillPage.model_validate_json(payload)
            rows = await build_unmatched_fill_alert_rows(self._repo, page, now)
        except Exception as exc:
            logger.warning("Could not read an unmatched fill: {}", type(exc).__name__)
            return
        for row in rows:
            try:
                await self._persist_and_fanout_row(row, now)
            except Exception as exc:
                logger.warning("Could not page an unmatched fill: {}", type(exc).__name__)

    async def _dispatch_admin_revocation(
        self,
        topic: str,
        payload: bytes,
        now: datetime,
    ) -> bool:
        """Dispatch one administrative authority-reduction event when matched."""
        handlers = {
            "admin.scope_revoked": self._scope_revalidator.handle_scope_revoked,
            "admin.user_deactivated": self._scope_revalidator.handle_user_deactivated,
            "admin.membership_revoked": self._scope_revalidator.handle_membership_revoked,
        }
        handler = handlers.get(topic)
        if handler is None:
            return False
        try:
            await handler(payload, self._repo, now)
        except Exception as exc:
            logger.warning("sidecar: {topic} handler raised: {err}", topic=topic, err=exc)
        return True

    async def _persist_margin_residual_alert(
        self, alert_row: AlertEventInsertRow, now: datetime
    ) -> bool:
        """Report whether the scanner can rely on a durable alert row.

        Returns:
            True for a confirmed insert or dedup hit, False after unconfirmed exhaustion.
        """
        exhausted = False

        def mark_exhausted() -> None:
            """Keep the incident eligible for another scan."""
            nonlocal exhausted
            exhausted = True

        await self._persist_and_fanout_row(alert_row, now, on_exhausted=mark_exhausted)
        return not exhausted

    async def _insert_for_fanout(
        self,
        alert_row: AlertEventInsertRow,
        now: datetime,
        on_exhausted: Callable[[], None] | None,
    ) -> tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]] | None:
        """Persist an alert row and notify ``on_exhausted`` only on unconfirmed exhaustion."""
        queued = await self._insert_alert_event_with_outage_retry(alert_row, now)
        if queued is _PersistStatus.EXHAUSTED:
            if on_exhausted is not None:
                on_exhausted()
            return None
        if queued is _PersistStatus.ALREADY_COMMITTED:
            return None
        return queued

    async def _persist_and_fanout_row(
        self,
        alert_row: AlertEventInsertRow,
        now: datetime,
        *,
        on_exhausted: Callable[[], None] | None = None,
    ) -> None:
        """Insert the alert row + fan out via policy routing.

        ``route_alert_to_devices`` runs before any ``alert_deliveries`` insert,
        and ``AlertDelivery.device_public_id`` is non-null. When routing
        returns no eligible devices, no delivery row is inserted and nothing
        is left ``queued``.

        If post-commit read-back hits a database outage, queued pushes remain
        recoverable via the retry loop while the live WebSocket frame is
        skipped; if language lookup hits an outage after read-back, the live
        frame has already been emitted and queued pushes still recover via the
        retry loop.

        Args:
            alert_row: Row minted by an ``AlertRule.evaluate`` call.
            now: Entry-boundary timestamp (threaded from ``_dispatch``).
            on_exhausted: Optional callback fired only when persistence
                exhausts outage retries without confirming a durable commit.
        """
        queued = await self._insert_for_fanout(alert_row, now, on_exhausted)
        if queued is None:
            return
        event_public_id, recipients, android = queued
        try:
            with database_outage_boundary():
                event = await self._repo.get_alert_event_by_public_id(event_public_id)
        except DatabaseUnavailableError as exc:
            logger.warning(
                "sidecar: alert_event {pid} committed; read-back deferred during database outage:"
                " {err}",
                pid=event_public_id,
                err=exc,
            )
            return
        if event is None:
            logger.warning(
                "sidecar: freshly inserted alert_event {pid} missing on read-back —"
                " skipping fanout",
                pid=event_public_id,
            )
            return
        await self._publish_alert_event_frame(event, now)
        if self._android is not None:
            for delivery in android:
                await self._try_android_attempt_queued(event_public_id, delivery["public_id"], now)
        if not recipients:
            logger.info(
                "sidecar: routing cascade suppressed all devices for alert_event {pid}"
                " (user={user}, alert_type={at})",
                pid=event_public_id,
                user=alert_row.get("user_public_id"),
                at=alert_row.get("alert_type"),
            )
            return
        recipient_user_pid = event["user_public_id"]
        try:
            with database_outage_boundary():
                languages = await self._repo.get_default_languages_for_users([recipient_user_pid])
        except DatabaseUnavailableError as exc:
            logger.warning(
                "sidecar: alert_event {pid} committed; language lookup deferred during database"
                " outage: {err}",
                pid=event_public_id,
                err=exc,
            )
            return
        user_language = languages.get(recipient_user_pid)
        expires_at = now + _DEFAULT_DELIVERY_TTL
        for device, delivery_pid in recipients:
            target = _DeliveryTarget(
                delivery_public_id=delivery_pid,
                device=device,
                event=event,
                user_language=user_language,
                expires_at=expires_at,
                created_at=now,
            )
            await self._try_apns_attempt_delivery(event_public_id, target, now)

    async def _try_android_attempt_queued(
        self, event_public_id: str, delivery_public_id: str, now: datetime
    ) -> None:
        """Attempt an already-queued FCM delivery, deferring cleanly on database outage."""
        assert self._android is not None
        try:
            await self._android.attempt_queued(delivery_public_id, now)
        except DatabaseUnavailableError as exc:
            logger.warning(
                "sidecar: alert_event {pid} committed; FCM attempt {did} deferred during"
                " database outage: {err}",
                pid=event_public_id,
                did=delivery_public_id,
                err=exc,
            )

    async def _try_apns_attempt_delivery(
        self, event_public_id: str, target: _DeliveryTarget, now: datetime
    ) -> None:
        """Attempt an already-queued APNs delivery, deferring cleanly on database outage."""
        try:
            await self._attempt_delivery(target, now)
        except DatabaseUnavailableError as exc:
            logger.warning(
                "sidecar: alert_event {pid} committed; APNs attempt {did} deferred during"
                " database outage: {err}",
                pid=event_public_id,
                did=target.delivery_public_id,
                err=exc,
            )

    async def _publish_alert_event_frame(self, event: AlertEventRow, now: datetime) -> None:
        """Emit an ``AlertEventData`` frame onto the ZMQ bus.

        Powers the web live-refresh path. The bridge subscribes
        to the ``alerts.`` prefix and forwards the frame to authenticated
        WebSocket clients with per-user scope enforcement. Sequence is
        allocated against the actual topic so consumer-side gap detection
        is per-topic — matching the publisher convention used elsewhere
        in the codebase (``executors/base.py``).

        Args:
            event: Active SCD2 row read back after ``_insert_alert_event``;
                the publish frame mirrors its provenance, scope, and
                resolved title/body.
            now: Entry-boundary timestamp (threaded from
                ``_persist_and_fanout_row``).
        """
        topic = f"alerts.{event['user_public_id']}.{event['alert_type']}"
        tracker = self._publisher.tracker
        seq = tracker.next_sequence(topic)
        frame = AlertEventData.model_validate(
            {
                "type": "alert_event",
                "sequence_id": seq,
                "public_id": event["public_id"],
                "timestamp": now,
                "session_id": tracker.session_id,
                "user_public_id": event["user_public_id"],
                "operator_public_id": event["operator_public_id"],
                "wallet_public_id": event["wallet_public_id"],
                "alert_type": event["alert_type"],
                "priority": event["priority"],
                "is_safety_critical": event["is_safety_critical"],
                "title": event["title"],
                "body": event["body"],
                "payload": event["payload"],
                "dedup_key": event["dedup_key"],
                "thread_key": event["thread_key"],
                "source_topic": event["source_topic"],
            }
        )
        await self._publisher.send(topic, frame)

    async def _wait_outage_retry_delay(self, delay: float) -> bool:
        """Sleep up to ``delay`` seconds unless stop is signaled first."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
        return not self._stop_event.is_set()

    async def _evaluate_rule_with_outage_retry(
        self,
        rule: AlertRule,
        topic: str,
        payload: bytes,
        now: datetime,
    ) -> list[AlertEventInsertRow] | None:
        """Retry one rule's ``evaluate`` call across transient database outages.

        Only the failing rule is retried so sibling rules never evaluate or
        page twice. Non-outage exceptions propagate unchanged to ``_dispatch``.
        """
        attempt = 0
        while True:
            try:
                with database_outage_boundary():
                    return await rule.evaluate(topic, payload, self._repo, now)
            except DatabaseUnavailableError as exc:
                if attempt == len(_DISPATCH_OUTAGE_RETRY_DELAYS_S):
                    logger.warning(
                        "sidecar: dropped rule {rule} on topic={topic} after database outage"
                        " retries: {err}",
                        rule=type(rule).__name__,
                        topic=topic,
                        err=exc,
                    )
                    return None
                delay = _DISPATCH_OUTAGE_RETRY_DELAYS_S[attempt]
                logger.warning(
                    "sidecar: retrying rule {rule} on topic={topic} in {delay}s after database"
                    " outage: {err}",
                    rule=type(rule).__name__,
                    topic=topic,
                    delay=delay,
                    err=exc,
                )
                if not await self._wait_outage_retry_delay(delay):
                    return None
                attempt += 1

    async def _confirm_pinned_event_committed(
        self, pinned: AlertEventInsertRow, pinned_pid: str
    ) -> bool:
        """Verify whether the pinned alert identity is already committed in the database."""
        with database_outage_boundary():
            existing = await self._repo.get_alert_event_by_public_id(pinned_pid)
        return (
            existing is not None
            and existing["user_public_id"] == pinned["user_public_id"]
            and existing["alert_type"] == pinned["alert_type"]
        )

    async def _insert_alert_event_with_outage_retry(
        self,
        alert_row: AlertEventInsertRow,
        now: datetime,
    ) -> (
        tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]]
        | _PersistStatus
    ):
        """Retry alert persistence across a short database outage without duplicating rows.

        The ``public_id`` is pinned before the first attempt. Before any retry
        after a transient outage, the sidecar checks whether that ``public_id``
        already committed so an ambiguous disconnect cannot insert the alert
        twice. If the first commit lands between the pre-retry check and the
        retry insert, only an ``IntegrityError`` whose matching ``public_id``,
        ``user_public_id``, and ``alert_type`` exist in the database is treated
        as already committed; unrelated integrity errors propagate unchanged.
        Exhausted retries return ``_PersistStatus.EXHAUSTED`` so callers can
        revert in-memory suppression without affecting confirmed commits.
        """
        pinned: AlertEventInsertRow = alert_row.copy()
        pinned_pid = pinned.get("public_id") or str(uuid7())
        pinned["public_id"] = pinned_pid
        attempt = 0
        while True:
            try:
                if attempt > 0 and await self._confirm_pinned_event_committed(pinned, pinned_pid):
                    return _PersistStatus.ALREADY_COMMITTED
                try:
                    with database_outage_boundary():
                        inserted = await self._insert_alert_event(pinned, now)
                    return _PersistStatus.ALREADY_COMMITTED if inserted is None else inserted
                except IntegrityError:
                    if await self._confirm_pinned_event_committed(pinned, pinned_pid):
                        return _PersistStatus.ALREADY_COMMITTED
                    raise
            except DatabaseUnavailableError as exc:
                if attempt == len(_DISPATCH_OUTAGE_RETRY_DELAYS_S):
                    logger.warning(
                        "sidecar: dropped alert_type={at} pid={pid} after database outage"
                        " retries: {err}",
                        at=pinned.get("alert_type"),
                        pid=pinned_pid,
                        err=exc,
                    )
                    return _PersistStatus.EXHAUSTED
                delay = _DISPATCH_OUTAGE_RETRY_DELAYS_S[attempt]
                logger.warning(
                    "sidecar: retrying alert_type={at} pid={pid} in {delay}s after database"
                    " outage: {err}",
                    at=pinned.get("alert_type"),
                    pid=pinned_pid,
                    delay=delay,
                    err=exc,
                )
                if not await self._wait_outage_retry_delay(delay):
                    return _PersistStatus.EXHAUSTED
                attempt += 1

    async def _insert_alert_event(
        self,
        alert_row: AlertEventInsertRow,
        now: datetime,
    ) -> tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]] | None:
        """Commit the alert, its dedup claim and all routed pushes together."""
        sid = self._tracker.session_id
        seq = self._tracker.next_sequence(_ZMQ_STREAM)
        event = AlertEventRow(
            known_to=KNOWN_TO_MAX,
            public_id=alert_row.get("public_id") or str(uuid7()),
            session_id=sid,
            sequence_id=seq,
            timestamp=now,
            user_public_id=alert_row["user_public_id"],
            operator_public_id=alert_row.get("operator_public_id"),
            wallet_public_id=alert_row.get("wallet_public_id"),
            alert_type=alert_row["alert_type"],
            priority=alert_row["priority"],
            is_safety_critical=alert_row.get("is_safety_critical", False),
            title=alert_row["title"],
            body=alert_row["body"],
            payload=alert_row.get("payload"),
            dedup_key=alert_row.get("dedup_key"),
            thread_key=alert_row.get("thread_key"),
            source_topic=alert_row.get("source_topic"),
        )
        push_beta = self._push_beta_provider() if self._push_beta_provider is not None else None
        android = (
            await self._android.prepare_deliveries(event, now, push_beta)
            if self._android is not None
            else []
        )
        devices = (
            await route_alert_to_devices(alert=event, repo=self._repo, now=now, push_beta=push_beta)
            if self._apns is not None
            else []
        )
        apns = [self._prepare_delivery(event=event, device=device, now=now) for device in devices]
        enriched = AlertEventInsertRow(**event)
        deliveries = [*android, *apns]
        if enriched["alert_type"] in (PORTFOLIO_DRIFT_ALERT_TYPE, LIVE_HALT_ALERT_TYPE) or (
            enriched.get("dedup_key") or ""
        ).startswith(
            (
                LIVE_WALLET_PAGE_PREFIX,
                RECOVERY_REFUSAL_PAGE_PREFIX,
                STOP_ENDED_KEY_PREFIX,
                FULL_FILL_COMMAND_PREFIX,
                KRAKEN_SPOT_LISTING_DEDUP_PREFIX,
            )
        ):
            if await self._repo.insert_alert_event_if_dedup_absent(enriched, deliveries) is None:
                return None
        else:
            await self._repo.insert_alert_event(enriched, deliveries)
        return (
            event["public_id"],
            [(device, row["public_id"]) for device, row in zip(devices, apns, strict=True)],
            android,
        )

    def _prepare_delivery(
        self,
        *,
        event: AlertEventRow,
        device: NotificationDeviceRow,
        now: datetime,
    ) -> AlertDeliveryInsertRow:
        """Prepare one queued ``alert_deliveries`` row with denormalised scope and 6 h TTL."""
        sid = self._tracker.session_id
        seq = self._tracker.next_sequence(_ZMQ_STREAM)
        return AlertDeliveryInsertRow(
            public_id=str(uuid7()),
            session_id=sid,
            sequence_id=seq,
            timestamp=now,
            alert_event_public_id=event["public_id"],
            device_public_id=device["public_id"],
            user_public_id=event["user_public_id"],
            operator_public_id=event.get("operator_public_id"),
            wallet_public_id=event.get("wallet_public_id"),
            status="queued",
            attempt_count=0,
            last_attempt_at=None,
            next_attempt_at=None,
            expires_at=now + _DEFAULT_DELIVERY_TTL,
            apns_id=None,
            error_reason=None,
            created_at=now,
        )

    async def _attempt_once(
        self,
        delivery_public_id: str,
        device: NotificationDeviceRow,
        event: AlertEventRow,
        now: datetime,
        *,
        user_language: str | None = None,
    ) -> None:
        """Run one APNs send attempt from raw identifiers (test and fanout helper)."""
        target = _DeliveryTarget(
            delivery_public_id=delivery_public_id,
            device=device,
            event=event,
            user_language=user_language,
        )
        await self._attempt_delivery(target, now)

    async def _expire_if_past_deadline(
        self,
        delivery_public_id: str,
        prior_reason: str | None,
        deadline: datetime,
        now: datetime,
    ) -> bool:
        """Transition a delivery to ``failed`` without sending when ``now >= deadline``."""
        if now < deadline:
            return False
        await self._fail_expired_delivery(delivery_public_id, prior_reason, now)
        return True

    async def _attempt_delivery(
        self, target: _DeliveryTarget | _QueuedDeliveryTarget, now: datetime
    ) -> None:
        """Skip overlapping attempts for the same delivery in this sidecar.

        Check and claim the delivery before the first await so the live and
        retry loops cannot both charge it or share an active APNs identifier.
        A later tick can retry any row still due after completion or cancellation.
        """
        _ = now
        delivery_id = target.delivery_public_id
        if delivery_id in self._apns_in_flight:
            return
        self._apns_in_flight.add(delivery_id)
        try:
            await self._admit_and_send_delivery(target)
        finally:
            self._apns_in_flight.remove(delivery_id)

    async def _admit_and_send_delivery(
        self, target: _DeliveryTarget | _QueuedDeliveryTarget
    ) -> None:
        """Check admission, send an eligible APNs delivery and persist its outcome.

        Before reserving an attempt, ``ScopeRevalidator.should_skip_send``
        decides whether the event's scope is still active and a fresh UTC check
        enforces the resolved delivery deadline (``expires_at`` or
        ``created_at + 6 h``). Queued APNs deliveries then run
        ``admit_and_charge_apns_delivery`` to verify queued status, active APNs
        device registration, rollout gate, and routing preferences in one
        guarded repository transaction that commits the attempt increment and
        returns the refreshed device row, followed by a fresh UTC deadline
        check immediately before payload assembly and ``ApnsClientPool.send``.
        The admission predicate MUST remain pure and synchronous (no I/O, no
        awaits) because it runs inside the repository transaction while the
        delivery row is locked on PostgreSQL or while SQLite holds its writer
        lock; quiet-hours evaluation may load timezone data on a first cache
        miss and may log a warning for an invalid stored timezone (both are
        synchronous and bounded). Remaining non-atomic windows on the queued
        path are: a scope revocation that has not yet cancelled the
        ``alert_deliveries`` row (bounded by the revocation path's own
        latency), a device or preference change committed after the
        ``REPEATABLE READ`` snapshot starts but before commit (``REPEATABLE
        READ`` does not lock those tables), and the commit-to-send gap before
        ``ApnsClientPool.send``. A later queued attempt reads a fresh snapshot.
        Other workers may already have admitted attempts against older snapshots.
        Live fan-out targets keep the ``_bump_attempt`` path (reusing the
        pre-charge clock sample for the pre-bump deadline check) followed by
        fresh scope and deadline checks. Deliveries past their deadline
        transition to ``failed`` without sending. Otherwise, bounds
        ``ApnsClientPool.send`` with ``_APNS_SEND_TIMEOUT_S``, and computes retry
        backoff and SCD2 transition times from fresh UTC timestamps.

        Note:
            If ``ApnsClientPool.send`` hits the 30s timeout after APNs already
            accepted the push before the HTTP/2 response returned, the row
            can stay ``queued`` and a subsequent retry can duplicate the push
            (collapsed per ``thread_key`` via ``apns-collapse-id`` when set).
        """
        apns = self._apns
        if apns is None:
            return
        admission_now = self._clock()
        with database_outage_boundary():
            if await self._cancel_if_scope_revoked(
                target.delivery_public_id, target.event, admission_now
            ):
                return
            deadline_now = (
                self._clock() if isinstance(target, _QueuedDeliveryTarget) else admission_now
            )
            deadline = await self._resolve_delivery_deadline(target, deadline_now)
            if await self._expire_if_past_deadline(
                target.delivery_public_id,
                target.prior_error_reason,
                deadline,
                deadline_now,
            ):
                return
            admitted = await self._charge_delivery_attempt(target)
            if admitted is None:
                return
            admitted_target, current_attempt = admitted
            send_now = self._clock()
            if await self._expire_if_past_deadline(
                admitted_target.delivery_public_id,
                admitted_target.prior_error_reason,
                deadline,
                send_now,
            ):
                return
        await self._send_admitted_delivery(apns, admitted_target, current_attempt)

    async def _charge_delivery_attempt(
        self, target: _DeliveryTarget | _QueuedDeliveryTarget
    ) -> tuple[_DeliveryTarget, int] | None:
        """Reserve an attempt for a live target or atomically admit a queued one."""
        if isinstance(target, _QueuedDeliveryTarget):
            return await self._admit_and_charge_queued(target)
        return await self._bump_live_attempt(target)

    async def _bump_live_attempt(
        self, target: _DeliveryTarget
    ) -> tuple[_DeliveryTarget, int] | None:
        """Commit a live-fanout attempt increment and re-check scope before send."""
        current_attempt = await self._bump_attempt(target.delivery_public_id, self._clock())
        if current_attempt is None:
            logger.info(
                "sidecar: delivery {pid} no longer queued at bump time —"
                " concurrent cancel / terminal transition wins",
                pid=target.delivery_public_id,
            )
            return None
        if await self._cancel_if_scope_revoked(
            target.delivery_public_id, target.event, self._clock()
        ):
            return None
        return target, current_attempt

    async def _send_admitted_delivery(
        self,
        apns: ApnsClientPool,
        target: _DeliveryTarget,
        attempt_number: int,
    ) -> None:
        """Build the APNs payload, execute the bounded send, and apply its result.

        APNs HTTP transport stays outside ``database_outage_boundary()``; only
        outcome persistence is wrapped so a database drop right after the send
        defers to the retry loop (which may resend the push, collapsed via
        ``apns-id`` / ``apns-collapse-id``) rather than crashing the worker.
        """
        payload = _build_apns_payload(target.event, user_language=target.user_language)
        try:
            result = await asyncio.wait_for(
                apns.send(
                    env=target.device["env"],
                    device_token=target.device["device_token"],
                    payload=payload,
                    apns_topic=self._apns_topic,
                    options=ApnsDeliveryOptions(
                        priority=_priority_to_apns(target.event["priority"]),
                        push_type="alert",
                        collapse_id=target.event.get("thread_key"),
                        notification_id=_apns_notification_id(target.delivery_public_id),
                    ),
                ),
                timeout=_APNS_SEND_TIMEOUT_S,
            )
        except Exception as exc:
            with database_outage_boundary():
                await self._handle_send_exception(target, attempt_number, exc, self._clock())
            return
        with database_outage_boundary():
            await self._apply_result(target, attempt_number, result, self._clock())

    async def _handle_send_exception(
        self,
        target: _DeliveryTarget,
        attempt_number: int,
        exc: Exception,
        now: datetime,
    ) -> None:
        """Classify a raised APNs send exception and schedule retry or failure."""
        is_network = is_network_delivery_error(exc)
        error_reason = _format_exception_reason(exc)
        logger.warning(
            "sidecar: APNs send raised — scheduling retry"
            " delivery={pid}, attempt={n}, network_error={net}, err={err}",
            pid=target.delivery_public_id,
            n=attempt_number,
            net=is_network,
            err=error_reason,
        )
        if is_network:
            await self._schedule_network_retry_or_fail(target, attempt_number, error_reason, now)
            return
        await self._schedule_retry_or_fail(target, attempt_number, error_reason, now)

    async def _cancel_if_scope_revoked(
        self,
        delivery_public_id: str,
        event: AlertEventRow,
        now: datetime,
    ) -> bool:
        """Cancel one delivery when its authority is stale at an admission check.

        Args:
            delivery_public_id: Delivery whose APNs attempt is being admitted.
            event: Alert event carrying the recipient and desk scope.
            now: Dispatch timestamp used for the cancellation transition.

        Returns:
            Whether the delivery was cancelled and the caller must stop.
        """
        if not await self._scope_revalidator.should_skip_send(event, self._repo, now):
            return False
        await self._mark_cancelled(delivery_public_id, "scope_revoked", now)
        logger.info(
            "sidecar: scope revoked mid-send — cancelled delivery={pid}"
            " user={user} operator={op} wallet={wal}",
            pid=delivery_public_id,
            user=event["user_public_id"],
            op=event.get("operator_public_id"),
            wal=event.get("wallet_public_id"),
        )
        return True

    async def _bump_attempt(self, delivery_public_id: str, now: datetime) -> int | None:
        """Return the attempt number committed by the repository, or refuse.

        The repository increments the selected queued version in its guarded
        transaction. Missing, terminal or concurrently closed versions return
        None so the caller does not send an unallocated attempt.
        """
        return await self._repo.begin_delivery_attempt(
            delivery_public_id,
            transition_at=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(_ZMQ_STREAM),
        )

    async def _apply_result(
        self,
        target: _DeliveryTarget,
        attempt_number: int,
        result: ApnsSendResult,
        now: datetime,
    ) -> None:
        """Route an APNs result to the correct SCD2 terminal / retry transition."""
        sid = self._tracker.session_id
        seq = self._tracker.next_sequence(_ZMQ_STREAM)
        if result.status == "success":
            outcome_sequence = next(self._apns_outcome_sequence)
            await self._repo.mark_delivery_sent(
                target.delivery_public_id,
                apns_id=result.apns_id,
                transition_at=now,
                session_id=sid,
                sequence_id=seq,
            )
            await self._maybe_log_outage_recovery(
                target.device["env"], target.delivery_public_id, now, outcome_sequence
            )
            return
        if result.status == "unregistered":
            await self._repo.mark_delivery_unregistered(
                target.delivery_public_id,
                transition_at=now,
                session_id=sid,
                sequence_id=seq,
            )
            device_sid = self._tracker.session_id
            device_seq = self._tracker.next_sequence(_ZMQ_STREAM)
            await self._repo.deactivate_notification_device_scd2(
                target.device["public_id"],
                reason="unregistered",
                timestamp=now,
                session_id=device_sid,
                sequence_id=device_seq,
            )
            return
        if result.status == "config_error":
            error_reason = f"config_error:{result.description}"[:_MAX_ERROR_REASON_LEN]
            logger.error(
                "sidecar: APNs configuration error — leaving device active"
                " delivery_public_id={pid}, device_public_id={dev}, env={env},"
                " apns_topic={topic}, status_code={code}, reason={reason}",
                pid=target.delivery_public_id,
                dev=target.device["public_id"],
                env=target.device["env"],
                topic=self._apns_topic,
                code=result.status_code,
                reason=result.description,
            )
            await self._repo.mark_delivery_failed(
                target.delivery_public_id,
                error_reason=error_reason,
                transition_at=now,
                session_id=sid,
                sequence_id=seq,
            )
            return
        await self._schedule_retry_or_fail(
            target,
            attempt_number,
            (result.description or result.status)[:_MAX_ERROR_REASON_LEN],
            now,
        )

    async def _schedule_retry_or_fail(
        self,
        target: _DeliveryTarget,
        attempt_number: int,
        error_reason: str,
        now: datetime,
    ) -> None:
        """Give up at 3 attempts for rejects/HTTP errors or schedule next retry."""
        if attempt_number >= _RETRY_GIVE_UP_AFTER_ATTEMPTS:
            logger.warning(
                "sidecar: alert delivery failed after retries"
                " — delivery_public_id={pid}, attempts={n}, error_reason={err}",
                pid=target.delivery_public_id,
                n=attempt_number,
                err=error_reason,
            )
            await self._mark_failed(target.delivery_public_id, error_reason, now)
            return
        backoff_s = _backoff_seconds(attempt_number)
        next_attempt_at = now + timedelta(seconds=backoff_s)
        await self._persist_retry_schedule(
            target.delivery_public_id,
            attempt_number,
            next_attempt_at,
            error_reason,
            now,
        )

    async def _schedule_network_retry_or_fail(
        self,
        target: _DeliveryTarget,
        attempt_number: int,
        error_reason: str,
        now: datetime,
    ) -> None:
        """Persist network backoff and register it before recovery can take the backlog."""
        env = target.device["env"]
        outcome_sequence = next(self._apns_outcome_sequence)
        async with self._outage_locks[env]:
            deadline = await self._resolve_delivery_deadline(target, now)
            if now >= deadline:
                await self._fail_expired_delivery(target.delivery_public_id, error_reason, now)
                return
            backoff_s = _backoff_seconds(attempt_number, cap_s=_NETWORK_BACKOFF_CAP_S)
            next_attempt_at = min(now + timedelta(seconds=backoff_s), deadline)
            if await self._persist_retry_schedule(
                target.delivery_public_id,
                attempt_number,
                next_attempt_at,
                error_reason,
                now,
            ):
                self._record_outage_delay(
                    env,
                    target.delivery_public_id,
                    _OutageDelay(attempt_number, deadline, now, outcome_sequence),
                )

    async def _resolve_delivery_deadline(
        self, target: _DeliveryTarget | _QueuedDeliveryTarget, now: datetime
    ) -> datetime:
        """Return the outage-retry expiration deadline for ``target``.

        Uses ``target.expires_at`` when set, otherwise ``created_at + 6 h``.
        Falls back to reading the active delivery row when ``_attempt_once`` was
        invoked directly without pre-loaded row timestamps.
        """
        if target.expires_at is not None:
            return target.expires_at
        if target.created_at is not None:
            return target.created_at + _DEFAULT_DELIVERY_TTL
        row = await self._repo.get_delivery_by_public_id(target.delivery_public_id)
        if row is not None:
            return _deadline_for_delivery_row(row)
        return now

    async def _fail_expired_delivery(
        self, delivery_public_id: str, prior_reason: str | None, now: datetime
    ) -> None:
        """Transition a delivery whose outage TTL elapsed to terminal ``failed``."""
        reason = _expired_error_reason(prior_reason)
        logger.warning(
            "sidecar: alert delivery expired during outage"
            " — delivery_public_id={pid}, error_reason={err}",
            pid=delivery_public_id,
            err=reason,
        )
        await self._mark_failed(delivery_public_id, reason, now)

    async def _persist_retry_schedule(
        self,
        delivery_public_id: str,
        attempt_number: int,
        next_attempt_at: datetime,
        error_reason: str | None,
        now: datetime,
    ) -> bool:
        """Return whether the queued delivery's retry schedule was committed."""
        bounded_reason = error_reason[:_MAX_ERROR_REASON_LEN] if error_reason is not None else None
        return await persist_retry_schedule(
            self._repo,
            RetryScheduleUpdate(
                delivery_public_id=delivery_public_id,
                attempt_count=attempt_number,
                next_attempt_at=next_attempt_at,
                error_reason=bounded_reason,
                transition_at=now,
            ),
            clock=self._clock,
            allocate_write=lambda: (
                self._tracker.session_id,
                self._tracker.next_sequence(_ZMQ_STREAM),
            ),
        )

    def _record_outage_delay(
        self,
        env: str,
        delivery_public_id: str,
        delay: _OutageDelay,
    ) -> None:
        """Keep only the most recent delays in the recovery backlog.

        Older deliveries continue on their persisted retry schedules.
        """
        window = self._outage_windows.get(env)
        if window is None:
            window = self._outage_windows[env] = _OutageWindow(
                delay.observed_at, delay.outcome_sequence
            )
        delayed = window.delayed
        delayed.pop(delivery_public_id, None)
        delayed[delivery_public_id] = delay
        if len(delayed) > _MAX_OUTAGE_EXPEDITE_IDS:
            del delayed[next(iter(delayed))]

    async def _maybe_log_outage_recovery(
        self, env: str, recovered_delivery_public_id: str, now: datetime, outcome_sequence: int
    ) -> None:
        """Log one recovery summary for ``env`` and expedite its delayed backlog.

        Because outage tracking is scoped per APNs environment, the first
        successful send in ``env`` closes only that environment's outage window
        and expedites only queued deliveries delayed in ``env``.
        """
        async with self._outage_locks[env]:
            window = self._outage_windows.get(env)
            if window is None or window.start_sequence > outcome_sequence:
                return
            recovered: dict[str, _OutageDelay] = {}
            remaining: dict[str, _OutageDelay] = {}
            for pid, delay in window.delayed.items():
                if delay.outcome_sequence > outcome_sequence:
                    remaining[pid] = delay
                else:
                    recovered[pid] = delay
            if remaining:
                first = min(remaining.values(), key=lambda delay: delay.outcome_sequence)
                self._outage_windows[env] = _OutageWindow(
                    first.observed_at, first.outcome_sequence, remaining
                )
            else:
                del self._outage_windows[env]
        cutoff = self._clock()
        delayed = {pid: delay for pid, delay in recovered.items() if delay.deadline > cutoff}
        logger.warning(
            "sidecar: {count} deliveries delayed by an outage in env={env}"
            " (started_at={t1}, recovered_at={t2}, tracked for recovery)",
            count=len(delayed),
            env=env,
            t1=window.started_at.isoformat(),
            t2=now.isoformat(),
        )
        await self._expedite_outage_backlog(delayed, recovered_delivery_public_id)

    async def _expedite_outage_backlog(
        self,
        delayed: dict[str, _OutageDelay],
        recovered_delivery_public_id: str,
    ) -> None:
        """Advance still-queued retries for the attempt that saw the outage."""
        for pid in sorted(delayed):
            if pid == recovered_delivery_public_id:
                continue
            row = await self._repo.get_delivery_by_public_id(pid)
            attempt_count = delayed[pid].attempt_count
            if row is None or row["status"] != "queued" or row["attempt_count"] != attempt_count:
                continue
            write_now = self._clock()
            next_attempt = row.get("next_attempt_at")
            if next_attempt is None or next_attempt <= write_now:
                continue
            await self._persist_retry_schedule(
                pid,
                attempt_count,
                write_now,
                row.get("error_reason"),
                max(write_now, row["timestamp"]),
            )

    async def _drain_outbox(self, now: datetime) -> None:
        """Process ready or expired ``status='queued'`` rows on startup (crash recovery).

        Ordered ``last_attempt_at ASC NULLS FIRST`` (never-attempted rows
        first, then longest-waiting retries). Honours persisted
        ``next_attempt_at`` backoff while still expiring rows already past
        their outage TTL regardless of APNs sender availability.

        Bulk-prefetches events and languages for queued APNs rows in the
        eligible batch (skipping ``provider='fcm'`` rows). Each queued APNs
        row uses a fresh UTC timestamp for scope and deadline checks. The
        repository checks device registration and routing policy in the same
        transaction that allocates the attempt.
        """
        _ = now
        queued = await self._repo.list_queued_deliveries_all()
        queued.sort(
            key=lambda r: (
                r.get("last_attempt_at") or datetime(1970, 1, 1, tzinfo=UTC),
                r["created_at"],
            )
        )
        drain_now = self._clock()
        eligible = [row for row in queued if _is_drain_eligible(row, drain_now)]
        caches = await self._prefetch_caches_for_rows(eligible)
        for row in eligible:
            await self._safe_attempt_on_queued_row(row, self._clock(), caches=caches)

    async def _prefetch_caches_for_rows(
        self, rows: list[AlertDeliveryRow]
    ) -> _PrefetchedBatchCaches:
        """Bulk-load alert events and recipient languages for queued APNs rows.

        Skips ``provider='fcm'`` rows, whose delivery path owns its own
        authoritative lookups. Returns a :class:`_PrefetchedBatchCaches`
        bundle, deduplicating IDs so underlying SELECTs touch each APNs
        event or user at most once per batch. Admission reads active device
        registration, device prefs, and user defaults in one atomic transaction
        per attempt.
        """
        apns_rows = [row for row in rows if row.get("provider", "apns") != "fcm"]
        if not apns_rows:
            return _PrefetchedBatchCaches(events={}, languages={})
        event_pids = [row["alert_event_public_id"] for row in apns_rows]
        user_pids = list(dict.fromkeys(row["user_public_id"] for row in apns_rows))
        events_cache = await self._repo.get_alert_events_by_public_ids(event_pids)
        languages_cache = await self._repo.get_default_languages_for_users(user_pids)
        return _PrefetchedBatchCaches(events=events_cache, languages=languages_cache)

    async def _safe_attempt_on_queued_row(
        self,
        row: AlertDeliveryRow,
        now: datetime,
        *,
        caches: _PrefetchedBatchCaches | None = None,
    ) -> None:
        """Execute ``_attempt_on_queued_row`` isolating per-row errors from the batch."""
        try:
            await self._attempt_on_queued_row(row, now, caches=caches)
        except Exception as exc:
            logger.warning(
                "sidecar: retry attempt failed unexpectedly for delivery={pid}: {err}",
                pid=row["public_id"],
                err=exc,
            )

    async def _resolve_queued_event(
        self, event_pid: str, caches: _PrefetchedBatchCaches | None
    ) -> AlertEventRow | None:
        """Resolve an alert event from batch prefetch caches or fall back to DB."""
        if caches is not None and event_pid in caches.events:
            return caches.events[event_pid]
        return await self._repo.get_alert_event_by_public_id(event_pid)

    async def _resolve_user_language(
        self, user_pid: str, caches: _PrefetchedBatchCaches | None
    ) -> str | None:
        """Resolve recipient language preference from batch prefetch caches or DB."""
        if caches is not None and user_pid in caches.languages:
            return caches.languages[user_pid]
        language_map = await self._repo.get_default_languages_for_users([user_pid])
        return language_map.get(user_pid)

    def _allows_queued_apns_context(
        self,
        target: _QueuedDeliveryTarget,
        admission: ApnsAdmissionContext,
    ) -> bool:
        """Evaluate rollout gate and routing preferences with a fresh UTC timestamp.

        Runs synchronously inside ``admit_and_charge_apns_delivery`` while the
        transaction holds the delivery guard; quiet-hours evaluation may load
        timezone data on a first cache miss and may log a warning for an invalid
        stored timezone (both synchronous and bounded).
        """
        if self._push_beta_provider is not None and not self._push_beta_provider().includes(
            target.user_public_id
        ):
            return False
        return allows_device_alert(
            target.device_public_id,
            target.event,
            admission["device_prefs"],
            admission["user_defaults"],
            self._clock(),
        )

    @staticmethod
    def _require_refusal_version(outcome: ApnsAdmissionRefusal) -> tuple[int, int]:
        """Extract required SCD2 version id and attempt count from a refusal."""
        if outcome.version_id is None or outcome.attempt_count is None:
            raise ValueError(
                f"guarded refusal {outcome.refusal!r} requires version_id and attempt_count"
            )
        return outcome.version_id, outcome.attempt_count

    async def _handle_queued_admission_refusal(
        self,
        delivery_public_id: str,
        outcome: ApnsAdmissionRefusal,
    ) -> None:
        """Apply the guarded transition or log for an atomic admission refusal."""
        if outcome.refusal == "not_queued":
            logger.info(
                "sidecar: delivery {pid} no longer queued at admission time —"
                " concurrent cancel / terminal transition wins",
                pid=delivery_public_id,
            )
            return
        expected_version_id, expected_attempt_count = self._require_refusal_version(outcome)
        refusal_now = self._clock()
        if outcome.refusal == "device_inactive":
            logger.info(
                "sidecar: delivery={pid} target device inactive —"
                " marking unregistered (no APNs call)",
                pid=delivery_public_id,
            )
            applied = await self._mark_unregistered_no_device(
                delivery_public_id,
                refusal_now,
                expected_version_id=expected_version_id,
                expected_attempt_count=expected_attempt_count,
            )
        else:
            applied = await self._mark_cancelled_at_attempt(
                delivery_public_id,
                "routing_suppressed",
                refusal_now,
                expected_version_id=expected_version_id,
                expected_attempt_count=expected_attempt_count,
            )
        if not applied:
            logger.info(
                "sidecar: delivery={pid} refusal for attempt {attempt} version {vid}"
                " superseded by a newer attempt or delivery version; leaving it untouched",
                pid=delivery_public_id,
                attempt=expected_attempt_count,
                vid=expected_version_id,
            )

    async def _admit_and_charge_queued(
        self, target: _QueuedDeliveryTarget
    ) -> tuple[_DeliveryTarget, int] | None:
        """Atomically verify queued APNs admission and allocate one attempt.

        The ``admits`` callback MUST stay pure and synchronous (no I/O, no
        awaits) because the repository evaluates it inside the database
        transaction while PostgreSQL locks the delivery row or SQLite holds its
        writer lock; quiet-hours evaluation may load timezone data on a first
        cache miss and may log a warning for an invalid stored timezone (both
        are synchronous and bounded). PostgreSQL serialization conflicts
        (SQLSTATE ``40001``) log at INFO and leave the delivery queued with its
        schedule intact for the next retry tick without entering outage backoff;
        remaining windows are unpropagated scope revocations, device/preference
        updates committed between snapshot start and commit, and the
        commit-to-send gap. Each queued attempt checks current preferences in
        its own snapshot. Concurrent workers may see the same earlier state.
        """
        request = ApnsAdmissionRequest(
            delivery_public_id=target.delivery_public_id,
            user_public_id=target.user_public_id,
            device_public_id=target.device_public_id,
            transition_at=self._clock(),
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(_ZMQ_STREAM),
            admits=lambda ctx: self._allows_queued_apns_context(target, ctx),
        )
        try:
            outcome = await self._repo.admit_and_charge_apns_delivery(request)
        except Exception as exc:
            if _is_pg_serialization_failure(exc):
                logger.info(
                    "sidecar: queued APNs admission serialized out for delivery={pid} —"
                    " leaving queued for next retry tick: {err}",
                    pid=target.delivery_public_id,
                    err=exc,
                )
            else:
                logger.warning(
                    "sidecar: queued APNs admission failed for delivery={pid}: {err}",
                    pid=target.delivery_public_id,
                    err=exc,
                )
            return None
        if isinstance(outcome, ApnsAdmissionRefusal):
            await self._handle_queued_admission_refusal(target.delivery_public_id, outcome)
            return None
        return (
            _DeliveryTarget(
                delivery_public_id=target.delivery_public_id,
                device=outcome.device,
                event=target.event,
                user_language=target.user_language,
                expires_at=target.expires_at,
                created_at=target.created_at,
                prior_error_reason=target.prior_error_reason,
            ),
            outcome.attempt,
        )

    async def _attempt_on_queued_row(
        self,
        row: AlertDeliveryRow,
        now: datetime,
        *,
        caches: _PrefetchedBatchCaches | None = None,
    ) -> None:
        """Load the source alert_event for one queued row and dispatch its attempt.

        Enforces the resolved delivery TTL before checking APNs sender
        availability so expired APNs rows transition to ``failed`` even when
        APNs is disabled or routing data is malformed. Hands a
        :class:`_QueuedDeliveryTarget` to ``_attempt_delivery`` for scope and
        deadline checks. The repository checks the active device and routing
        policy while allocating the attempt in one transaction. A final deadline
        check precedes ``ApnsClientPool.send``.
        The admission predicate MUST be pure and synchronous (no I/O, no awaits)
        because it runs while the delivery row is locked (PostgreSQL) or while
        SQLite holds its writer lock; quiet-hours evaluation may load timezone
        data on a first cache miss and may log a warning for an invalid stored
        timezone (both are synchronous and bounded). Remaining windows are an
        uncancelled scope revocation (bounded by the revocation path's latency),
        a device or preference update committed after the ``REPEATABLE READ``
        snapshot starts but before commit (``REPEATABLE READ`` does not lock
        those tables), and the commit-to-send gap. Missing events,
        inactive devices, and rows suppressed by the routing cascade transition
        to terminal ``failed``, ``unregistered``, or ``cancelled_scope`` instead
        of remaining ``queued``, while PostgreSQL serialization conflicts (INFO)
        and unexpected repository errors (WARNING) leave the row queued without
        consuming retry budget.
        """
        if row.get("provider", "apns") == "fcm":
            if self._android is not None:
                await self._android.attempt(row, now)
            return
        deadline = _deadline_for_delivery_row(row)
        if await self._expire_if_past_deadline(
            row["public_id"], row.get("error_reason"), deadline, self._clock()
        ):
            return
        if self._apns is None:
            return
        event = await self._resolve_queued_event(row["alert_event_public_id"], caches)
        if event is None:
            logger.warning(
                "sidecar: delivery={pid} references missing alert_event {evt} — marking failed",
                pid=row["public_id"],
                evt=row["alert_event_public_id"],
            )
            await self._mark_failed(row["public_id"], "alert_event missing", self._clock())
            return
        user_language = await self._resolve_user_language(row["user_public_id"], caches)
        target = _QueuedDeliveryTarget(
            delivery_public_id=row["public_id"],
            user_public_id=row["user_public_id"],
            device_public_id=row["device_public_id"],
            event=event,
            user_language=user_language,
            expires_at=row.get("expires_at"),
            created_at=row["created_at"],
            prior_error_reason=row.get("error_reason"),
        )
        await self._attempt_delivery(target, now)

    async def _mark_failed(self, delivery_public_id: str, error_reason: str, now: datetime) -> None:
        """Terminal failure with provenance stamped from this sidecar."""
        sid = self._tracker.session_id
        seq = self._tracker.next_sequence(_ZMQ_STREAM)
        await self._repo.mark_delivery_failed(
            delivery_public_id,
            error_reason=error_reason[:_MAX_ERROR_REASON_LEN],
            transition_at=now,
            session_id=sid,
            sequence_id=seq,
        )

    async def _mark_unregistered_no_device(
        self,
        delivery_public_id: str,
        now: datetime,
        *,
        expected_version_id: int,
        expected_attempt_count: int,
    ) -> bool:
        """Mark a delivery unregistered only if the observed queued SCD2 version still matches.

        Returns:
            ``True`` when transitioned, or ``False`` when another attempt,
            schedule rewrite, or terminal transition closed that version first.
        """
        return await self._repo.mark_delivery_unregistered_at_attempt(
            AlertDeliveryAttemptUnregisterWrite(
                public_id=delivery_public_id,
                expected_version_id=expected_version_id,
                expected_attempt_count=expected_attempt_count,
                transition_at=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_ZMQ_STREAM),
            )
        )

    async def _mark_cancelled(self, delivery_public_id: str, reason: str, now: datetime) -> None:
        """Terminal scope cancellation with provenance from this sidecar."""
        await self._repo.mark_delivery_cancelled(
            delivery_public_id,
            reason=reason[:_MAX_ERROR_REASON_LEN],
            transition_at=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(_ZMQ_STREAM),
        )

    async def _mark_cancelled_at_attempt(
        self,
        delivery_public_id: str,
        reason: str,
        now: datetime,
        *,
        expected_version_id: int,
        expected_attempt_count: int,
    ) -> bool:
        """Cancel a queued delivery only if the observed SCD2 version still matches.

        Returns:
            ``True`` when transitioned, or ``False`` when another attempt,
            schedule rewrite, or terminal transition closed that version first.
        """
        return await self._repo.mark_delivery_cancelled_at_attempt(
            AlertDeliveryAttemptCancelWrite(
                public_id=delivery_public_id,
                reason=reason[:_MAX_ERROR_REASON_LEN],
                expected_version_id=expected_version_id,
                expected_attempt_count=expected_attempt_count,
                transition_at=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_ZMQ_STREAM),
            )
        )

    async def _process_retry_queue_loop(self) -> None:
        """Wake every 30s and retry deliveries whose ``next_attempt_at`` arrived.

        Background task spawned in ``start()``; tears down when
        ``stop()`` sets the stop event. Each tick selects ready rows at tick
        entry and prefetches events and languages for queued APNs rows only
        (skipping ``provider='fcm'`` rows). Each queued APNs row receives a
        fresh UTC timestamp for scope and deadline checks. The repository
        checks device registration and routing policy in the same transaction
        that allocates the attempt, so later rows use fresh admission data
        even when earlier sends are slow.

        Why every send is bounded: both retry selections
        (``list_deliveries_ready_for_retry`` and ``list_queued_deliveries_all``)
        already include rows whose ``next_attempt_at`` is in the past, but this
        loop processes rows sequentially, and an unbounded
        ``self._apns.send(...)`` can block indefinitely inside ``aioapns``
        (pool acquire, a stalled socket, or an unresolved response future)
        during a network outage. One hung send would stall this task without
        raising to ``_run_workers`` and strand every due row even after the
        network recovers. Bounding each send with ``_APNS_SEND_TIMEOUT_S`` and
        isolating per-row errors keeps the retry scheduler advancing. FCM rows
        are intentionally left untouched when ``_android is None``.
        """
        while not self._stop_event.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=_RETRY_LOOP_INTERVAL_S)
            if self._stop_event.is_set():
                return
            tick_now = self._clock()
            try:
                with database_outage_boundary():
                    rows = await self._repo.list_deliveries_ready_for_retry(tick_now)
                    caches = await self._prefetch_caches_for_rows(rows)
            except DatabaseUnavailableError as exc:
                logger.warning(
                    "Notify sidecar retry poll deferred during database outage: {}",
                    exc,
                )
                continue
            for row in rows:
                await self._safe_attempt_on_queued_row(row, self._clock(), caches=caches)


def _priority_to_apns(priority: str) -> int:
    """Map ``AlertPriority`` to the APNs ``apns-priority`` header value.

    Args:
        priority: ``low`` / ``medium`` / ``high``.

    Returns:
        ``10`` for ``high``; ``5`` for ``low`` / ``medium``
        (throttleable).
    """
    return 10 if priority == "high" else 5


def _build_apns_payload(event: AlertEventRow, *, user_language: str | None = None) -> JsonObject:
    """Assemble the APNs payload dict from a persisted ``AlertEventRow``.

    Keeps the ``aps.alert.title`` / ``aps.alert.body`` mapping
    explicit rather than leaking row shape through.
    Optional ``thread-id`` and custom context only appear when the
    source row actually carried them, minimising the 4KB APNs
    payload budget.

    When ``user_language`` is non-null AND the event payload carries
    ``title_loc_key``/``body_loc_key`` (emitted by localized notify rules),
    the title/body are resolved through ``snapper.i18n.catalog.render``
    so the APNs push renders in the recipient's chosen language.
    Falls back to the EN ``event.title``/``event.body`` columns for
    legacy rows / users with no preference. ``loc_args`` lists are
    coerced to ``str`` per element so integer args like
    ``%lld`` placeholders work without callers having to pre-stringify.

    APNs refuses a payload above ``_APNS_PAYLOAD_MAX_BYTES``. A payload that
    is too large keeps only the custom keys a tap needs, and as a last step it
    also uses the stored text, whose length the database bounds.

    Args:
        event: Persisted ``AlertEventRow`` as returned by
            ``get_alert_event_by_public_id``.
        user_language: Recipient's ``User.default_language``
            preference, or ``None`` when never set.

    Returns:
        JSON-ready dict to hand to ``ApnsClientPool.send``.
    """
    text = _resolve_localized_title_body(event, user_language)
    custom: JsonObject = {
        key: value
        for key, value in (event.get("payload") or {}).items()
        if key not in _APNS_PAYLOAD_SKIP_KEYS
    }
    payload = _assemble_apns_payload(event, text, custom)
    if _apns_payload_fits(payload):
        return payload
    logger.warning(
        "sidecar: APNs payload too large, custom context dropped — alert_event={pid}",
        pid=event["public_id"],
    )
    custom = {key: value for key, value in custom.items() if key in _APNS_PAYLOAD_TAP_KEYS}
    payload = _assemble_apns_payload(event, text, custom)
    if _apns_payload_fits(payload):
        return payload
    return _assemble_apns_payload(event, (event["title"], event["body"]), custom)


def _apns_payload_fits(payload: JsonObject) -> bool:
    """Return whether APNs accepts the payload, encoded the way ``aioapns`` sends it."""
    return len(json.dumps(payload, ensure_ascii=False).encode()) <= _APNS_PAYLOAD_MAX_BYTES


def _assemble_apns_payload(
    event: AlertEventRow, text: tuple[str, str], custom: JsonObject
) -> JsonObject:
    """Combine the alert text, the custom keys and the alert's own fields.

    Args:
        event: Persisted alert row.
        text: Title and body to show.
        custom: Custom keys to send next to ``aps``.

    Returns:
        JSON-ready APNs payload.
    """
    title, body = text
    aps: JsonObject = {
        "alert": {"title": title, "body": body},
    }
    thread_key = event.get("thread_key")
    if thread_key is not None:
        aps["thread-id"] = thread_key
    return {
        "aps": aps,
        **custom,
        "alert_type": event["alert_type"],
        "priority": event["priority"],
    }


_APNS_PAYLOAD_MAX_BYTES: Final = 4096
"""Largest payload APNs accepts for an alert push."""

_APNS_PAYLOAD_TAP_KEYS: frozenset[str] = frozenset({"alert_event_public_id", "deep_link_path"})
"""Custom keys the iOS app reads when the user taps a push."""

_APNS_PAYLOAD_SKIP_KEYS: frozenset[str] = frozenset(
    {
        "aps",
        "title_loc_key",
        "title_loc_args",
        "body_loc_key",
        "body_loc_args",
        "cancelled_protective_orders",
        "kept_orders",
        "open_positions",
    }
)
"""Keys excluded from the APNs custom payload.

``aps`` is rewritten by ``_build_apns_payload`` directly. The four
``*_loc_key``/``*_loc_args`` keys are an internal contract between
notify rules and the backend resolver — iOS does not consume them
(the backend resolves the title/body server-side), so we strip them
from the wire payload to (a) save the 4 KB APNs budget and (b)
avoid leaking exchange/instrument/reason values in a second place.
The lists of a live-halt page can exceed that budget on their own. The
body already summarizes them, and the stored alert keeps them in full.
"""


def _resolve_localized_title_body(
    event: AlertEventRow, user_language: str | None
) -> tuple[str, str]:
    """Return localized ``(title, body)`` for the APNs alert dict.

    Thin wrapper around ``snapper.i18n.catalog.resolve_alert_strings``
    that supplies the AlertEventRow shape — the same helper is used by
    the REST alert-history endpoints so the two surfaces share a
    single fallback funnel (no risk of divergent legacy-row behavior
    between APNs and REST).
    """
    return catalog.resolve_alert_strings(
        payload=event.get("payload"),
        fallback_title=event["title"],
        fallback_body=event["body"],
        user_language=user_language,
        log_context=f"alert_event={event['public_id']}",
    )


def _apns_notification_id(delivery_public_id: str) -> str:
    """Derive a deterministic APNs ``apns-id`` UUID for one delivery row.

    Using a fixed namespace ensures every retry of the same delivery carries
    an identical ``apns-id`` across ticks, workers, and process restarts.

    Args:
        delivery_public_id: Stable ``AlertDelivery.public_id`` business key.

    Returns:
        Canonical lowercase UUIDv5 string suitable for the HTTP/2 ``apns-id``
        header.
    """
    return str(uuid5(_APNS_ID_NAMESPACE, delivery_public_id))
