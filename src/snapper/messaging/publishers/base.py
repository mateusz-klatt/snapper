"""Base class for market data publisher services.

Provides common functionality for ZeroMQ-based publishers that stream
real-time market data from exchanges.
"""

import asyncio
import collections
import contextlib
import heapq
import math
import random
import zlib
from abc import ABC
from abc import abstractmethod
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Container
from collections.abc import Iterable
from collections.abc import Sequence
from contextlib import aclosing
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from enum import Enum
from enum import StrEnum
from functools import lru_cache
from functools import partial
from itertools import batched
from operator import itemgetter
from time import monotonic
from time import perf_counter_ns
from time import time as wall_clock
from typing import Any
from typing import Final
from typing import cast
from uuid import uuid7

import zmq
import zmq.asyncio
from loguru import logger
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.services.market_persist_policy import MarketDataType as PersistDataType
from snapper.application.services.market_persist_policy import MarketPersistPolicy
from snapper.application.services.settings import SettingsService
from snapper.config.settings import get_settings
from snapper.config.settings import get_settings_service
from snapper.config.settings import get_settings_with_service
from snapper.core.candle_identity import deterministic_candle_public_id
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_TICK_PERSISTENCE_LOSS
from snapper.core.json_types import JsonObject
from snapper.core.types import AllExchange
from snapper.core.types import ExchangeEnum
from snapper.core.types import FrameOrigin
from snapper.core.types import HealthStatusEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import MarketDataType
from snapper.core.types import MarketDataTypeEnum
from snapper.core.types import PriceBasis
from snapper.core.types import TradeSideEnum
from snapper.data.repository import Repository
from snapper.data.repository import get_repository
from snapper.data.repository import repair_source_versions
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import InstrumentFeedHealthUpsertRow
from snapper.data.repository_types import RepairSourceVersion
from snapper.data.repository_types import TickUpsertRow
from snapper.data.repository_types import TradeUpsertRow
from snapper.infrastructure.exchanges._subscription_health import _SymbolEntry
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleItem
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleMark
from snapper.infrastructure.network.egress_observability import EgressSnapshotPublisher
from snapper.infrastructure.network.egress_observability import resolve_egress_container_id
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import initialize_public_egress_policy
from snapper.infrastructure.network.egress_pool import public_egress_pool
from snapper.infrastructure.network.egress_pool import public_egress_timeout
from snapper.infrastructure.network.egress_pool import safely_initialize_egress_pool
from snapper.infrastructure.symbols.functions import get_market_data_capability_exclusions
from snapper.infrastructure.symbols.functions import resolve_symbol_public_id
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.tick_probe import get_probe
from snapper.messaging.infrastructure.trade_probe import get_probe as get_trade_probe
from snapper.messaging.infrastructure.validated_socket import HWM_MARKET_DATA
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.candle_aggregator import LateCandleDrop
from snapper.messaging.publishers.candle_aggregator import SeededIncompleteWindow
from snapper.messaging.publishers.candle_seed_buffer import DeferredCandleAggregator
from snapper.messaging.publishers.kraken_candle_catchup import CatchupRepairWindow
from snapper.messaging.publishers.kraken_candle_catchup import complete_repair_windows
from snapper.messaging.publishers.kraken_candle_catchup import repair_read_start
from snapper.messaging.publishers.minute_completion import MINUTE_SWEEP_MARGIN_S
from snapper.messaging.publishers.minute_completion import MinuteCompletionEmitter
from snapper.messaging.publishers.native_candle_finalizer import NativeCandleFinalizer
from snapper.messaging.publishers.native_candle_finalizer import is_complete_historical_minute
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.publishers.quote_funding_capture import KrakenQuoteFundingCapture
from snapper.messaging.publishers.startup import connect_publisher_exchange
from snapper.messaging.publishers.tick_writer_telemetry import TickWriterTelemetry
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.schemas.data import TickData
from snapper.messaging.schemas.data import TradeData
from snapper.messaging.schemas.messages import MarketDataMessage
from snapper.messaging.topics.builders import heartbeat_topic_from_component
from snapper.messaging.topics.builders import market_topic
from snapper.utils.logging import set_log_context

_EXCHANGE_NOT_INIT_MSG = "Exchange client not initialized"
_REPO_NOT_INIT_MSG = "Repository not initialized"
_CANDLE_SWEEP_INTERVAL_S: Final[float] = 1.0
_CANDLE_SEED_TIMEOUT_S: Final[float] = 120.0

_TICK_WRITE_QUEUE_MAX = 20_000
_TICK_WRITER_DROP_LOG_INTERVAL_S = 30.0
_TICK_WRITER_SHUTDOWN_POLL_S = 0.5
_tick_writer_drop_counters: dict[str, list[float]] = {}

_SWEEP_YIELD_EVERY: Final[int] = 50
"""Flat bars published between cooperative yields during a minute sweep.

A sweep can run to roughly 1500 symbols in one pass. Without a yield the
whole pass occupies the event loop, and the client-side candle queue uses
drop-oldest — so a slow sweep would evict REAL bars in order to publish flat
ones, which is exactly backwards. Yielding lets the 1m consumer drain while
the sweep is still going.
"""

_CANDLE_WRITE_QUEUE_MAX = 20_000
_CANDLE_WRITER_DROP_LOG_INTERVAL_S = 1.0
_CANDLE_WRITER_SHUTDOWN_POLL_S = 0.5
_candle_writer_drop_counters: dict[str, list[float]] = {}

_TRADE_WRITE_QUEUE_MAX: Final = 400_000
"""Measured trade-writer queue cap that stays near 500 MiB per publisher.

A Python 3.14 measurement of the retained ``TradeUpsertRow`` dict, keys,
and values was 1,293 bytes; the measured ``asyncio.Queue`` slot was
8.29 bytes. At 1,301.29 bytes per entry, 400,000 rows retain about
496.40 MiB while rounding below the raw 500 MiB capacity of 402,900.
"""
_TRADE_WRITER_HIGH_WATER_FRACTION: Final = 0.8
"""Warn at 80 percent depth, leaving about 99 MiB before eviction."""
_TRADE_WRITER_DEPTH_LOG_INTERVAL_S: Final = 60.0
_TRADE_WRITER_DROP_LOG_INTERVAL_S = 1.0
_TRADE_WRITER_SHUTDOWN_POLL_S = 0.5
_trade_writer_depth_counters: dict[str, list[float]] = {}
_trade_writer_drop_counters: dict[str, list[float]] = {}
_TRADE_ID_LRU_MAX_PER_SYMBOL: int = 1000
"""Bounded per-symbol LRU cache size for trade-id deduplication."""
_TRADE_DEDUP_DROP_LOG_INTERVAL_S: Final = 60.0
_TRADE_MISSING_EXECUTED_AT_DROP_LOG_INTERVAL_S: Final = 60.0

_CRASH_DRAIN_TIMEOUT_S: Final = 10.0
"""Time that a crashed publisher gets to write its queued rows."""

_CRASH_CANCEL_STEP_S: Final = 1.0
_CRASH_CANCEL_ATTEMPTS: Final = 8
"""Cancellations of a stuck stop, more than the waits in its drain steps that swallow one."""

_FAILED_START_DISCONNECT_TIMEOUT_S: Final = 5.0

_CONSUMER_RESTART_BACKOFF_S = 2.0

_CANDLE_ITEM_FAILURE_LIMIT = 5
"""Failures in a row after which the candle loop ends and is restarted. One failed
candle must not end it, because closing the stream drops the queued bars and makes
every pair start over; a lasting fault still needs the restart and its pause."""
_LIVENESS_RECOVERY_THRESHOLD_S_DEFAULT = 300
_MIN_RECOVERY_INTERVAL_S = 60.0
_RECOVERY_BACKOFF_INITIAL_S: Final = 1.0
"""First sleep between failed liveness-recovery attempts."""
_RECOVERY_BACKOFF_CAP_S: Final = 60.0
"""Upper bound on the capped-exponential backoff between recovery attempts.

Recovery never abandons a dark feed: it keeps rebuilding the venue
connection with this backoff ceiling until fresh messages resume or the
publisher stops. This replaces the previous single ``asyncio.wait_for``
attempt bounded at 90 seconds, which cancelled a Spot reconnect mid
subscription-replay (~195 s of work) on every cycle and left the public
feeds dark for hours after a multi-minute network outage."""
_RECOVERY_ATTEMPT_TIMEOUT_S: Final = 180.0
"""Upper bound on a SINGLE liveness-recovery attempt.

The 2026-06-09 blackout fault test proved an attempt can hang forever
OUTSIDE the venue-level connect timeout (a subscription replay queued
behind a wedged subscribe lock), and a hung attempt holds the recovery
lock — silencing every future liveness trigger while the feed stays
connected-but-dark until a process restart. Bounding the whole attempt
turns any unforeseen hang into ``recovery attempt N raised TimeoutError``
plus a retry. Attempts are idempotent (subscription caches survive and
replay re-marks tracker entries with preserved budgets), and 180 s gives
~3.6x headroom over the worst venue's healthy attempt (~50 s of paced
Futures replay plus rate-limit cooldowns) — the bound MUST exceed a
healthy attempt or recovery would churn half-replayed connections
forever."""
_RECOVERY_JITTER_FRACTION: Final = 0.2
"""Plus/minus fractional jitter applied to each recovery backoff so
independent publishers do not synchronise their reconnect attempts."""
_RECOVERY_PROGRESS_GRACE_S: Final = 45.0
"""Window to observe for fresh messages after a recovery attempt before
treating the attempt as unsuccessful and backing off for another try.

Long enough for a successful reconnect plus paced subscription replay to
start delivering data; a failed reconnect resumes the backoff loop as
soon as the grace window elapses with no progress."""
_RECOVERY_PROGRESS_POLL_S: Final = 1.0
"""Poll cadence while observing for post-recovery message progress."""
_CANDLE_RECOVERY_PROGRESS_GRACE_S: Final = 120.0
"""Window to observe for a fresh native candle after a candle-triggered recovery.

A candle-triggered recovery rebuilds the socket and replays the OHLC
subscriptions, but the first candle only arrives at the next minute boundary,
so this grace must exceed the full-universe replay time plus that ~60 s
inter-bar latency. Reusing the shorter message grace would declare the attempt
unsuccessful before any candle could prove recovery and churn full WS restarts
(trades alone advance the message watermark, so candle progress must be observed
separately)."""
_DARK_FEED_EXIT_CEILING_S: Final = 1500.0
"""Maximum continuous message-silence (seconds) a publisher tolerates before
escalating from in-process recovery to a fatal process exit.

Persistent recovery (:meth:`MarketDataPublisherService._run_recovery_under_lock`)
handles the common case in process; this backstop only fires when a feed stays
dark far longer than any real reconnect needs — e.g. a wedged SDK or a recovery
bug. Exiting lets the process launcher respawn a fresh subprocess under its
crash-loop guards. Set well above the per-venue liveness thresholds (60-120 s)
so a normal multi-minute outage recovers in process without a restart.

INVARIANT: this MUST stay strictly greater than the launcher's
``_TOTAL_RESET_UPTIME_S`` (1200 s). A dark-exit process has run for at least
this ceiling before exiting, so a larger value guarantees its uptime exceeds
the launcher's long-healthy threshold — the launcher then treats every
dark-exit as a long-healthy death and resets the lifetime failed-restart
counter, so a genuinely prolonged outage produces an UNBOUNDED slow
restart-and-retry cadence (self-healing the instant connectivity returns)
rather than exhausting the lifetime restart budget and permanently abandoning
the feed (which would recreate the multi-hour dark-feed incident this work
fixes). The invariant is asserted in the test suite."""

_FEED_HEALTH_FLUSH_INTERVAL_S = 30.0
"""Cadence for persisting the subscription-health snapshot to the DB.

The publisher owns its exchange client's in-memory
:class:`SubscriptionHealthTracker`, which is lost on restart. Every
``_FEED_HEALTH_FLUSH_INTERVAL_S`` the publisher snapshots that tracker,
converts the tracker's monotonic-clock fields to wall-clock, and upserts
the current state into ``instrument_feed_health`` so operators can query
which symbols are dark, when each last received data, and why — after the
fact."""

_FEED_HEALTH_FLUSH_ALERT_AFTER: Final = 3
"""Consecutive failed feed-health flushes before the heartbeat turns WARNING.

One failed flush holds its state for a whole interval, long enough for several
heartbeats, so counting the first one would page on any brief database blip."""

_CANDLE_FLUSH_INTERVAL_S = 30.0
"""Cadence for the time-driven higher-TF candle flush (Phase 1b forward-fill).

Only started when ``candle_forward_fill`` is enabled, the full minute grid is
active, or the venue's scheduled closures end its open windows. Well under the
300s smallest synthesizable timeframe, so a wall-clock-sealed or forward-filled
higher-TF bar is at most ~one interval late.

Applies to the higher-TF flush ALONE. The native-1m finalizer used to share it
and now has :data:`_NATIVE_FINALIZE_INTERVAL_S`, because 10% of a 5-minute bar
is half of a one-minute one."""

_NATIVE_FINALIZE_INTERVAL_S: Final = 1.0
"""Cadence for the native-1m finalizer's time-driven release.

Deliberately NOT :data:`_CANDLE_FLUSH_INTERVAL_S`, which the two loops shared
until the cost of that became measurable. Thirty seconds was sized against the
300 s smallest synthesizable timeframe — 10% of that bar — and is still right
for the loop it was written for. Reused for a 60 s bar it is half the bar and
the DOMINANT term in how late a closed 1m candle becomes available: the grace
below explains a few seconds, the cadence explained up to thirty.

That matters beyond a chart. Strategies are to consume completed 1m bars, and a
bar arriving tens of seconds into the following minute is a different input
from one arriving at its start.

One second is cheap here in a way it would not be in the sibling loop: this
release walks held windows in memory and enqueues nothing when none has ended,
whereas the higher-TF flush also drains repair signals and publishes. It also
matches the cadence the margin arithmetic already assumes — see
``MINUTE_SWEEP_MARGIN_S``, budgeted against Kraken's own 1 Hz finalize tick.

Cutting the cadence does not make the bar prompt on its own. With minute
completion active the grace is the settle chain plus
:data:`_CANDLE_FLUSH_GRACE_S`, so worst-case release goes from roughly a minute
to about 26 s and no further. Shrinking what remains is a bar-integrity
decision about the settle, not a scheduling one."""

_CANDLE_FLUSH_GRACE_S = 5.0
"""Wall-clock slack the flush subtracts from ``now`` before sealing a minute/window.

Gives the venue a few seconds past a minute boundary to deliver its FINAL frame
for the just-ended minute before the flush finalizes it — otherwise that late
frame is dropped and the higher-TF bar is sealed with a stale value. Comfortably
covers typical kraken OHLC frame latency while keeping a forward-filled bar at most
~one flush interval plus this grace late."""

_CANDLE_REPAIR_DEBOUNCE_S: Final = 1.0
"""Debounce interval for coalescing late 1m corrections into one repair key."""

_RECOVERED_CANDLE_MAX_AGE_S: Final = 900
"""Age since its close at which a window lost to a feed break stops being news."""

_RECOVERED_CANDLE_RETRY_S: Final = 15.0
"""Pause between recovery attempts while a lost window is still news."""

_CANDLE_REPAIR_MAX_CONCURRENCY: Final = 4
"""Maximum concurrent durable re-derivation groups run by the repair loop."""

_CANDLE_REPAIR_PENDING_MAX: Final = 100_000
"""Maximum number of pending synthesized-candle repair keys retained in memory."""

_CANDLE_REPAIR_MAX_ATTEMPTS: Final = 3
"""Maximum repair attempts before abandoning a permanently unavailable source window."""

_CANDLE_REPAIR_LOCK_MAX_DEFERRALS: Final = 40
"""Per-key lock deferrals before charging the ordinary retry budget (about 19 minutes)."""

_CANDLE_REPAIR_LOCK_INITIAL_BACKOFF_S: Final = 2.0
"""First retry delay after PostgreSQL rolls back a contended repair."""

_CANDLE_REPAIR_LOCK_MAX_BACKOFF_S: Final = 30.0
"""Maximum per-key delay between retries for database lock contention."""

_SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS: Final = 60
"""Maximum source-gated seeded repair attempts before manual backfill warning."""

_HISTORICAL_REPAIR_MAX_ATTEMPTS: Final = _CANDLE_REPAIR_MAX_ATTEMPTS
"""Maximum attempts for unrevised historical-only repairs with missing 1m sources."""

_CATCHUP_REPAIR_SOURCE_ROW_LIMIT: Final[int] = 2880
"""Bound a reconciliation expanded to complete enclosing UTC days."""

_PARKED_REPAIR_SLOW_RETRY_S: Final = 600.0
"""Slow fallback cadence for parked missing-source repairs (external/missed wakes)."""

_PARKED_REPAIR_SLOW_SPREAD_S: Final = 120.0
"""Deterministic per-symbol spread added to slow repair/catchup recheck delays."""

_PARKED_REPAIR_MAX_AGE_S: Final = 21600.0
"""Maximum age of a parked missing-source repair before warning and abandoning."""

_CATCHUP_CLEAN_WINDOW_TTL_S: Final = 600.0
"""TTL after which verified clean catchup windows expire for slow verification."""

_PERSIST_SKIPPED_LOG_INTERVAL_S = 60.0
"""Cadence for the rate-limited ``persist_skipped_total`` log line.

Drops to disk are an expected condition (every wildcard tick that
isn't covered by a scope grant or explicit allowlist), so we want a
rough volume estimate in the logs but not one entry per skip."""

_WRITER_RECONNECT_INITIAL_BACKOFF_S: Final = 1.0
"""First sleep after a writer-session-lost recovery starts."""

_WRITER_RECONNECT_MAX_BACKOFF_S: Final = 30.0
"""Upper bound on the exponential backoff between writer session re-opens."""

_DISCONNECT_HINTS: Final = (
    "connection refused",
    "connection reset",
    "shutting down",
    "server closed the connection",
    "no connection",
    "broken pipe",
)
"""Substrings on a stringified exception that indicate the underlying DB
connection died (Postgres restart, network reset, fwall idle-out) rather
than a query-level problem (constraint violation, syntax error, timeout
on a still-live connection)."""

_TRADE_TRANSIENT_SQLSTATES: Final = frozenset({"40001", "57P03"})
"""Retryable PostgreSQL trade-writer failures outside connection class 08."""

_TRADE_ROW_INTEGRITY_SQLSTATES: Final = frozenset({"23505", "23514", "23502"})
"""Integrity failures whose outcome can depend on one trade row."""


class FeedDarkTooLongError(RuntimeError):
    """Raised by the heartbeat loop when a feed stays dark past the exit ceiling.

    Persistent in-process recovery handles ordinary outages; this signals
    that a feed has produced no messages for longer than
    ``_DARK_FEED_EXIT_CEILING_S`` despite recovery, so the publisher should
    exit non-zero and let the process launcher respawn a fresh subprocess
    under its crash-loop guards. The heartbeat loop re-raises it explicitly
    past its generic ``except Exception`` handler so it is never swallowed.
    """


class _WriterSessionLostError(Exception):
    """Pinned writer attempt needs a fresh session and retained-batch retry.

    The writer loop catches this to dispose the dead session and
    re-enter ``_open_*_writer_session()`` so a fresh connection is
    acquired. Connection failures, serialization aborts and candle lock
    acquisition failures use this retry path; row-dependent and
    statement-shaped failures have separate dispositions.
    """


class _TradeWriterBlockedError(RuntimeError):
    """Trade statement failure that must retain and retry the whole batch."""


def _is_disconnect_error(exc: Exception) -> bool:
    """Return ``True`` when ``exc`` indicates a lost DB connection.

    Combines SQLAlchemy's :attr:`DBAPIError.connection_invalidated`
    flag (the pool sets it when it has already invalidated the handle)
    with substring matches on common asyncpg / libpq disconnect
    messages. Conservative on purpose -- false negatives just mean we
    retry once more before recycling the session; false positives would
    force unnecessary pool churn on every transient error.

    Args:
        exc: The exception raised inside a writer flush.

    Returns:
        ``True`` when the writer loop should dispose the pinned session
        and re-open via :meth:`_open_*_writer_session`.
    """
    if isinstance(exc, DBAPIError) and getattr(exc, "connection_invalidated", False):
        return True
    msg = str(exc).lower()
    return any(hint in msg for hint in _DISCONNECT_HINTS)


def _database_sqlstate(exc: Exception) -> str | None:
    """Extract a structured SQLSTATE from SQLAlchemy or driver exceptions.

    Args:
        exc: Exception raised by the trade persistence call.

    Returns:
        The first driver SQLSTATE found, or ``None`` when unavailable.
    """
    sources: list[object] = [exc]
    if isinstance(exc, DBAPIError):
        sources.insert(0, exc.orig)
    for source in sources:
        sqlstate = _driver_sqlstate(source)
        if sqlstate is not None:
            return sqlstate
    return None


_CANDLE_LOCK_SQLSTATES: Final = frozenset({"55P03", "40001", "40P01"})
"""Rolled-back candle transactions that only lost a race for a lock.

``55P03`` is a lock timeout, ``40001`` a serialization failure and ``40P01`` a
deadlock. Retrying the same statements later succeeds, so neither a candle
write nor a candle repair may drop its work on them.
"""

_CANDLE_STATEMENT_TIMEOUT_SQLSTATE: Final = "57014"
"""A statement cancelled by ``statement_timeout``, which may or may not recur."""

_CANDLE_WRITER_TIMEOUT_MAX_RETRIES: Final = 5
"""Consecutive statement timeouts a candle batch survives before it is dropped.

A statement that is too slow under load usually succeeds later, but one that
is always too slow would hold the writer forever, so its retries are bounded.
"""


def _candle_write_needs_recovery(exc: Exception) -> bool:
    """Retain connection failures and lock-aborted candle writes for retry."""
    return _is_disconnect_error(exc) or _database_sqlstate(exc) in _CANDLE_LOCK_SQLSTATES


def _driver_sqlstate(source: object) -> str | None:
    """Probe one driver-level object for a structured SQLSTATE.

    The probe is duck-typed on purpose: psycopg exposes ``pgcode`` and
    ``diag.sqlstate``, other drivers expose ``sqlstate`` directly, and the
    object may be any driver's exception or ``None``.

    Returns:
        The first structured SQLSTATE found, or ``None`` when unavailable.
    """
    for attribute in ("sqlstate", "pgcode"):
        value = getattr(source, attribute, None)
        if isinstance(value, str):
            return value
    diag = getattr(source, "diag", None)
    diag_sqlstate = getattr(diag, "sqlstate", None)
    if isinstance(diag_sqlstate, str):
        return diag_sqlstate
    return None


def _is_transient_trade_write_error(exc: Exception) -> bool:
    """Return whether a trade write should use the writer retry/backoff path.

    Args:
        exc: Exception raised by the trade persistence call.

    Returns:
        ``True`` for lost connections, connection-class SQLSTATEs,
        unavailable servers, and serialization failures.
    """
    if _is_disconnect_error(exc):
        return True
    sqlstate = _database_sqlstate(exc)
    return sqlstate in _TRADE_TRANSIENT_SQLSTATES or (
        sqlstate is not None and sqlstate.startswith("08")
    )


_DATA_TYPES_FOR_RAIL: tuple[PersistDataType, ...] = ("ticks", "trades", "candles")
"""Data types checked by the publisher-start safety rail."""

_WILDCARD_SYMBOL: Final = "*"
"""Subscribe-all sentinel accepted in a publisher's symbol list.

It is a REQUEST, not an identity: data always arrives under concrete native
symbols, so the sentinel never appears as a key in any per-symbol state."""

_VENUE_META_KEY: Final = "venue"
"""Heartbeat ``meta`` key under which venue-specific health is nested.

One sub-object rather than a flat merge, so no venue contribution can shadow
``symbols``, ``symbol_count`` or ``running`` — see :class:`VenueFeedHealth`."""

_WriterQueue = (
    asyncio.Queue[TickUpsertRow] | asyncio.Queue[CandleUpsertRow] | asyncio.Queue[TradeUpsertRow]
)
type _WriterRow = TickUpsertRow | CandleUpsertRow | TradeUpsertRow
type _WriterFlush[WriterRow: _WriterRow] = Callable[[list[WriterRow]], Awaitable[None]]


@dataclass
class _WriterBatchState[WriterRow]:
    """Mutable writer batch state shared across session reconnects.

    Attributes:
        batch: Rows currently buffered by a writer loop.
        started_at: Event-loop timestamp when the current batch was opened.
    """

    batch: list[WriterRow]
    started_at: float | None = None


@lru_cache(maxsize=4096)
def _window_minutes(begin: datetime, width: int) -> frozenset[datetime]:
    """Return the full minute grid of one window, shared by every symbol's repair.

    Args:
        begin: UTC start of the window.
        width: Window width in seconds.

    Returns:
        The start of each minute in the window.
    """
    return frozenset(begin + timedelta(minutes=index) for index in range(width // 60))


@dataclass(frozen=True)
class _CandleRepairKey:
    """Natural key of a synthesized candle that must be re-derived."""

    symbol: str
    timeframe: str
    window_begin: datetime


type _CandleRepairEntry = tuple[_CandleRepairKey, int | None, frozenset[datetime] | None]
type _CandleRepairGroup = list[_CandleRepairEntry]
type _PrioritizedRepairHeapItem = tuple[datetime, int, _CandleRepairGroup]


@dataclass
class _PendingCandleRepair:
    """Repair state retained until the exact synthesized replacement commits."""

    required_sequence: int | None = None
    attempts: int = 0
    missing_source_attempts: int = 0
    expected_minute_count: int | None = None
    expected_source_minutes: frozenset[datetime] | None = None
    last_observed_minute_count: int | None = None
    output_sequence: int | None = None
    historical_only: bool = False
    revised: bool = False
    lock_deferrals: int = 0
    retry_at: float = -math.inf
    recovery_retry_at: float = -math.inf
    waiting_for_source: bool = False
    first_missing_source_at: float | None = None
    last_repair_round: int = -1
    source_version: int = 0
    historical_grid_ready: bool | None = None
    historical_window_end: datetime | None = None
    historical_checked_minutes: frozenset[datetime] | None = None


@dataclass(frozen=True)
class _RepairPopContext:
    """Clock and aggregator snapshot shared while popping one cached repair batch."""

    now_mono: float
    now_utc: datetime
    settled_cutoff: datetime
    aggregator: CandleAggregator


@dataclass(frozen=True)
class _CandleRepairResult:
    """Result of attempting one pending synthesized-candle repair."""

    key: _CandleRepairKey
    required_sequence: int | None
    done: bool
    output_sequence: int | None = None
    expected_source_minutes: frozenset[datetime] | None = None
    lock_sqlstate: str | None = None
    missing_sources: bool = False
    source_version: int = 0
    slow_retry_fired: bool = False


class _RepairMissingSources:
    """Sentinel returned when a repair read succeeded but 1m source minutes were missing."""


_REPAIR_MISSING_SOURCES: Final = _RepairMissingSources()


@dataclass(frozen=True)
class _LateCandleDropKey:
    """Natural key of a late 1m drop emitted by the pure aggregator."""

    symbol: str
    minute: datetime


@dataclass
class _PendingLateCandleDrop:
    """Late-drop state waiting for a matching committed correction row."""

    write_sequence: int | None = None
    repair_keys: set[_CandleRepairKey] = field(default_factory=set)


@dataclass(frozen=True)
class _EnqueuedCandleWrite:
    """Candle writer queue row with its publisher-assigned write sequence."""

    native_symbol: str
    row: CandleUpsertRow
    sequence: int


@dataclass(frozen=True)
class _TrackedCandleWrite:
    """Pinned candle row paired with its publisher-assigned write sequence."""

    row: CandleUpsertRow
    sequence: int


type TickPayloadValue = float | bool | None
"""Union of every value type in the tick payload deduplication tuple."""


class CompletionClock(StrEnum):
    """What moves minute completion and the higher-timeframe flush.

    ``WALL`` is the wall clock, the only state of a publisher whose completion
    does not follow its consumer. The other two exist only while it does.
    """

    WALL = "wall"
    """The wall clock drives the sweep and the flush."""

    WAITING = "waiting"
    """Nothing moves until a mark of the current generation is handled."""

    PROGRESS = "progress"
    """The newest handled mark of the current generation drives both."""


@dataclass(frozen=True)
class VenueFeedHealth:
    """Venue-specific health facts a publisher folds into its heartbeat.

    The heartbeat is built here, in the base publisher, but venue-specific
    health lives on the exchange CLIENT (which owns the venue protocol and its
    refusals). This is the seam between the two: a publisher that has such
    state overrides :meth:`MarketDataPublisherService._venue_feed_health`,
    reads it off its own client and returns it in this shape, exactly as
    ``_candle_price_basis_for`` and ``_market_schedule_state`` already let a
    subclass contribute a venue fact to a base-class decision. The base
    implementation contributes nothing, so no other publisher changes.

    Attributes:
        meta: Venue keys published under the heartbeat's ``meta.venue``
            sub-object. Nesting rather than merging is what ENFORCES the
            separation: a documented "do not reuse ``symbols``,
            ``symbol_count`` or ``running``" rule is only as good as the next
            venue author's memory, and a venue key silently overwriting
            ``symbol_count`` would corrupt the one surface an operator reads
            during an incident. Under one sub-object the collision is
            structurally impossible, and the key is omitted entirely when a
            venue contributes nothing, so every other publisher's heartbeat is
            byte-identical to before this hook existed.
        degraded: Whether the venue considers itself degraded. True escalates
            the heartbeat ``status`` to WARNING, alongside the existing
            write-buffer flush-error escalation.
    """

    meta: JsonObject
    degraded: bool


def _enqueue_or_drop_oldest_tick_write(
    queue: asyncio.Queue[TickUpsertRow],
    row: TickUpsertRow,
    label: str,
    *,
    emit_log: bool = True,
) -> TickUpsertRow | None:
    """Put a tick row on the writer queue, dropping the oldest if full.

    Distinct from the exchange-client-level drop helper because:

    1. Overflow here means "ZMQ subscribers already got the tick; the DB
       persistence path fell behind" — a different operator failure mode
       than the upstream WS-queue drop, so the log label and counter
       deliberately call out "persistence backlog".
    2. ``asyncio.Queue.join()`` requires one ``task_done()`` per
       successful ``put_nowait()``; the evicted row would otherwise leave
       an outstanding count and deadlock graceful shutdown. The helper
       calls ``task_done()`` for the evicted row to keep the join
       balance correct.

    Args:
        queue: Bounded writer queue.
        row: Tick row to enqueue for persistence.
        label: Human-readable label (typically the exchange name).
        emit_log: When ``True``, emit the standalone rate-limited warning.
            Publishers using :class:`TickWriterTelemetry` pass ``False``
            so enriched telemetry logs are emitted without duplication.

    Returns:
        The evicted oldest row when the queue was full, otherwise ``None``.
    """
    try:
        queue.put_nowait(row)
        return None
    except asyncio.QueueFull:
        if emit_log:
            counters = _tick_writer_drop_counters.setdefault(label, [0.0, 0.0])
            counters[0] += 1
            now = monotonic()
            if counters[1] <= 0.0 or now - counters[1] >= _TICK_WRITER_DROP_LOG_INTERVAL_S:
                elapsed_s = 0.0 if counters[1] <= 0.0 else now - counters[1]
                logger.warning(
                    f"{label}:tick-writer queue full, dropped {int(counters[0])} rows "
                    f"in last {elapsed_s:.1f}s "
                    f"(persistence backlog — ticks delivered to ZMQ subscribers but not persisted)"
                )
                counters[0] = 0.0
                counters[1] = now
        evicted = queue.get_nowait()
        queue.task_done()
        queue.put_nowait(row)
        return evicted


def _enqueue_or_drop_oldest_candle_write(
    queue: asyncio.Queue[CandleUpsertRow], row: CandleUpsertRow, label: str
) -> CandleUpsertRow | None:
    """Put a candle row on the writer queue, dropping the oldest if full.

    Mirrors :func:`_enqueue_or_drop_oldest_tick_write`; see that
    docstring for the rationale. The drop log carries a
    ``candle-writer`` label so operators can distinguish it from
    upstream WS-queue drops and from tick-writer drops.

    Args:
        queue: Bounded writer queue.
        row: Candle row to enqueue for persistence.
        label: Human-readable label (typically the exchange name).

    Returns:
        The evicted row when the queue was full, otherwise ``None``.
    """
    try:
        queue.put_nowait(row)
        return None
    except asyncio.QueueFull:
        counters = _candle_writer_drop_counters.setdefault(label, [0.0, 0.0])
        counters[0] += 1
        now = monotonic()
        if now - counters[1] >= _CANDLE_WRITER_DROP_LOG_INTERVAL_S:
            logger.warning(
                f"{label}:candle-writer queue full, dropped {int(counters[0])} rows "
                f"in last {now - counters[1]:.1f}s "
                f"(persistence backlog — candles delivered to ZMQ subscribers but not persisted)"
            )
            counters[0] = 0.0
            counters[1] = now
        evicted = queue.get_nowait()
        queue.task_done()
        queue.put_nowait(row)
        return evicted


def _enqueue_or_drop_oldest_trade_write(
    queue: asyncio.Queue[TradeUpsertRow], row: TradeUpsertRow, label: str
) -> None:
    """Put a trade row on the writer queue, dropping the oldest if full.

    Mirrors :func:`_enqueue_or_drop_oldest_tick_write`; see that
    docstring for the rationale. The drop log carries a
    ``trade-writer`` label so operators can distinguish it from
    upstream WS-queue drops and from tick/candle-writer drops.

    Args:
        queue: Bounded writer queue.
        row: Trade row to enqueue for persistence.
        label: Human-readable label (typically the exchange name).
    """
    try:
        queue.put_nowait(row)
    except asyncio.QueueFull:
        counters = _trade_writer_drop_counters.setdefault(label, [0.0, 0.0])
        counters[0] += 1
        now = monotonic()
        if now - counters[1] >= _TRADE_WRITER_DROP_LOG_INTERVAL_S:
            logger.warning(
                f"{label}:trade-writer queue full, dropped {int(counters[0])} rows "
                f"in last {now - counters[1]:.1f}s "
                f"(persistence backlog — trades delivered to ZMQ subscribers but not persisted)"
            )
            counters[0] = 0.0
            counters[1] = now
        evicted = queue.get_nowait()
        queue.task_done()
        del evicted
        queue.put_nowait(row)
    _warn_if_trade_writer_queue_high_water(queue, label)


def _warn_if_trade_writer_queue_high_water(
    queue: asyncio.Queue[TradeUpsertRow],
    label: str,
) -> None:
    """Rate-limit an alert when the trade writer crosses its high-water depth.

    Args:
        queue: Bounded trade writer queue after a successful admission.
        label: Human-readable label, typically the exchange name.
    """
    depth = queue.qsize()
    threshold = math.ceil(queue.maxsize * _TRADE_WRITER_HIGH_WATER_FRACTION)
    if depth != threshold:
        return
    counters = _trade_writer_depth_counters.setdefault(label, [0.0, 0.0])
    counters[0] += 1
    now = monotonic()
    if now - counters[1] < _TRADE_WRITER_DEPTH_LOG_INTERVAL_S:
        return
    logger.warning(
        f"{label}:trade-writer queue high-water crossed: depth={depth}/{queue.maxsize} "
        f"({_TRADE_WRITER_HIGH_WATER_FRACTION:.0%}), crossings={int(counters[0])}; "
        "persistence backlog approaching eviction"
    )
    counters[0] = 0.0
    counters[1] = now


class _TradeDedupState(Enum):
    """Track which delivery obligations a trade id has reached."""

    PUBLISHED = "published"
    OBLIGATED = "obligated"


async def _commit_historical_rows(
    repository: Repository,
    rows: list[CandleUpsertRow],
    sources: frozenset[RepairSourceVersion] | None,
) -> bool:
    """Write quiet historical rows, rechecking a single repair's sources when given.

    Args:
        repository: Durable candle store.
        rows: Complete synthesized rows.
        sources: The 1m versions one repaired row was derived from, or ``None``.

    Returns:
        False only when the given sources changed and nothing was written.
    """
    if sources is None:
        await repository.upsert_historical_synthesized_candles(rows)
        return True
    (row,) = rows
    return await repository.commit_repaired_synthesized_candle(row, sources)


class MarketDataPublisherService[T: ExchangeClientBase](RegisterableProcess, ABC):
    """Base service for publishing market data via ZMQ messaging."""

    _pending_candle_repairs: dict[_CandleRepairKey, _PendingCandleRepair]
    _unprotected_candle_repairs: collections.OrderedDict[_CandleRepairKey, None]

    _minute_emitter: MinuteCompletionEmitter | None = None
    """Live-evidence gate that completes the base 1m plane, or None.

    Declared on the class rather than in ``__init__`` on purpose: the
    complexity ratchet pins ``__init__`` at an exact statement count in both
    directions, and every read of this attribute (the tick and trade hot paths
    included) happens on publishers that will never own an emitter, for which
    the class default is exactly the right answer. :meth:`_configure_candle_consumers`
    assigns the instance attribute when the venue opts in AND the operator has
    switched minute completion on.
    """

    _feed_health_flush_failures: int = 0

    def __init__(self, symbols: list[str]) -> None:
        """Initialize the instance.

        Args:
            symbols: List of trading symbols to subscribe to.
        """
        self.settings = get_settings()
        self._input_symbols = symbols
        self.symbols = self._validate_symbols(symbols)
        if not self.symbols:
            logger.warning(
                f"{self.__class__.__name__}: No valid symbols provided; "
                "publisher will idle until updated"
            )
        self.pub_endpoint = self.settings.zmq_broker_xsub
        self.context: zmq.asyncio.Context | None = None
        self.publisher: ValidatedPublisher | None = None
        self.msg_publisher: MessagePublisher | None = None
        self._tracker: SequenceTracker = SequenceTracker()
        self.subscriber: ValidatedSubscriber | None = None
        self.running = False
        self.heartbeat_seq = 0
        self._last_data_timestamps: dict[str, float] = {}
        self._last_tick_payload: dict[str, tuple[TickPayloadValue, ...]] = {}
        self._seen_trade_ids: dict[str, collections.OrderedDict[str, _TradeDedupState]] = {}
        self._last_message_at = self._last_candle_msg_at = monotonic()
        self._public_egress_watchdog_since = 0.0
        self._consumes_native_candles: bool = False
        self._recovery_lock: asyncio.Lock = asyncio.Lock()
        self._last_recovery_at: float = 0.0
        self._recovery_tasks: set[asyncio.Task[None]] = set()
        self._unknown_symbols_logged: set[str] = set()
        self.repository: Repository | None = None
        self._instrument_cache: dict[str, str] = {}
        self._candle_id_cache: dict[tuple[str, str], tuple[datetime, str]] = {}
        self._exchange_client: T | None = None
        self._flush_errors: dict[str, int] = {
            "candle": 0,
            "tick": 0,
            "trade": 0,
            "feed_health": 0,
        }
        self._candle_batch_max_rows: int = 100
        self._tick_batch_max_rows: int = 500
        self._trade_batch_max_rows: int = 500
        self._batch_max_age_s: float = 0.05
        self._tick_write_queue: asyncio.Queue[TickUpsertRow] = asyncio.Queue(
            maxsize=_TICK_WRITE_QUEUE_MAX
        )
        self._tick_consumer_task: asyncio.Task[None] | None = None
        self._tick_writer_task: asyncio.Task[None] | None = None
        self._initialize_tick_pipeline_state()
        self._candle_write_queue: asyncio.Queue[CandleUpsertRow] = asyncio.Queue(
            maxsize=_CANDLE_WRITE_QUEUE_MAX
        )
        self._candle_consumer_tasks: list[asyncio.Task[None]] = []
        self._initialize_completion_state()
        self._candle_flush_loop_task: asyncio.Task[None] | None = None
        self._candle_repair_loop_task: asyncio.Task[None] | None = None
        self._pending_candle_repairs, self._unprotected_candle_repairs = (
            collections.OrderedDict(),
            collections.OrderedDict(),
        )
        self._pending_late_candle_drops: dict[_LateCandleDropKey, _PendingLateCandleDrop] = {}
        self._repair_drop_key_by_repair_key: dict[_CandleRepairKey, _LateCandleDropKey] = {}
        self._candle_repair_event: asyncio.Event = asyncio.Event()
        self._initialize_candle_write_tracking()
        self._candle_shutdown_repair_drain_active: bool = False
        self._native_finalizer: NativeCandleFinalizer | None = None
        self._native_finalize_flush_task: asyncio.Task[None] | None = None
        self._persist_intermediate_candles: bool = False
        self._candle_writer_task: asyncio.Task[None] | None = None
        self._candle_writer_session: AsyncSession | None = None
        self._initialize_trade_pipeline_state()
        self._persist_policy: MarketPersistPolicy | None = None
        self._persist_skipped_counters: dict[tuple[str, PersistDataType], list[float]] = {}
        self._feed_health_loop_task: asyncio.Task[None] | None = None
        self._extra_background_tasks: list[asyncio.Task[None]] = []
        self._egress_snapshot_publisher: EgressSnapshotPublisher | None = None

    def _initialize_tick_pipeline_state(self) -> None:
        """Initialize tick writer state, optional sampling, and telemetry."""
        self._quote_funding_capture: KrakenQuoteFundingCapture | None = None
        self._tick_writer_session: AsyncSession | None = None
        self._tick_writer_pending_batch: list[TickUpsertRow] = []
        self._tick_writer_backoff_s: float = _WRITER_RECONNECT_INITIAL_BACKOFF_S
        self._instrument_id_to_symbol: dict[str, str] = {}
        self._tick_writer_telemetry: TickWriterTelemetry = TickWriterTelemetry(
            label=str(self._get_exchange_name()),
            capacity=self._tick_write_queue.maxsize,
        )

    def _initialize_candle_write_tracking(self) -> None:
        """Initialize exact candle write identities, repair acknowledgements, retry timing and loss counts."""
        self._candle_seed_task: asyncio.Task[None] | None = None
        self._candle_seed_as_of: datetime | None = None
        self._deferred_seed_minute_writes: dict[_LateCandleDropKey, int] = {}
        self._candle_writer_backoff_s: float = _WRITER_RECONNECT_INITIAL_BACKOFF_S
        self._next_candle_write_sequence: int = 0
        self._candle_write_sequence_by_row_id: dict[int, _TrackedCandleWrite] = {}
        self._committed_candle_write_sequences: set[int] = set()
        self._candle_write_sequence_references: dict[int, int] = {}
        self._candle_repair_keys_by_sequence: dict[int, set[_CandleRepairKey]] = {}
        self._candle_repair_output_keys: dict[int, _CandleRepairKey] = {}
        self._candle_source_version_by_symbol: dict[str, int] = {}
        self._pending_candle_repairs_by_symbol: dict[str, set[_CandleRepairKey]] = {}
        self._waiting_candle_repairs_by_symbol: dict[str, set[_CandleRepairKey]] = {}
        self._catchup_clean_windows: dict[str, dict[tuple[str, datetime], float]] = {}
        self._catchup_clean_timeframes: dict[str, set[str]] = {}
        self._next_candle_repair_at: float = math.inf
        self._candle_repair_backlog = False
        self._candle_repair_round = 0
        self._repair_round_strategy: list[_PrioritizedRepairHeapItem] = []
        self._repair_round_recent: list[_PrioritizedRepairHeapItem] = []
        self._repair_round_ordinary: collections.deque[_CandleRepairGroup] = collections.deque()
        self._repair_round_heap_seq: int = 0
        self._repair_round_next_ready_at: float = math.inf
        self._repair_round_has_deferred_retries: bool = False
        self._repair_round_strategy_symbols: Container[str] = ()
        self._repair_round_dirty: bool = True
        self._candle_rows_lost: int = 0
        self._candle_item_failures: int = 0
        self._candle_timeout_retries: int = 0

    def _initialize_completion_state(self) -> None:
        """Initialize the aggregator slot and the state of consumer-driven completion.

        Completion starts on the wall clock. The first synchronization of a
        publisher whose completion follows its consumer moves it to waiting for
        the first mark.
        """
        self._candle_aggregator: CandleAggregator | None = None
        self._voided_candle_windows: set[_CandleRepairKey] = set()
        self._derived_repair_unknown_stats: dict[_CandleRepairKey, tuple[bool, bool]] = {}
        self._completion_clock: CompletionClock = CompletionClock.WALL
        self._completion_through: datetime | None = None
        self._stale_trade_candle_marks: int = 0
        self._consumer_lag_s: float | None = None
        self._consumer_lag_max_s: float | None = None

    def _initialize_trade_pipeline_state(self) -> None:
        """Initialize the trade queue, writer handles, retained batch, and counters."""
        self._trade_write_queue: asyncio.Queue[TradeUpsertRow] = asyncio.Queue(
            maxsize=_TRADE_WRITE_QUEUE_MAX
        )
        self._trade_writer_pending_batch: list[TradeUpsertRow] = []
        self._trade_consumer_task: asyncio.Task[None] | None = None
        self._trade_writer_task: asyncio.Task[None] | None = None
        self._trade_writer_session: AsyncSession | None = None
        self._trade_dedup_drop_counters: dict[str, list[float]] = {}
        self._trade_missing_executed_at_drop_counters: dict[str, list[float]] = {}

    def _require_repository(self) -> Repository:
        """Return initialized repository or raise an explicit runtime error.

        Returns:
            Initialized repository instance.

        Raises:
            RuntimeError: If repository setup has not completed.
        """
        repository = self.repository
        if repository is None:
            raise RuntimeError(_REPO_NOT_INIT_MSG)
        return repository

    def set_persist_policy(self, policy: MarketPersistPolicy | None) -> None:
        """Inject the :class:`MarketPersistPolicy` for selective DB-write gating.

        Called from the process-launcher path once the FastAPI lifespan
        has built the singleton policy. A ``None`` policy degrades the
        publisher to "persist everything" (legacy / test-mode behaviour)
        so tests + standalone subprocess paths that don't carry a
        policy reference continue to write every row.

        Args:
            policy: Configured :class:`MarketPersistPolicy` or ``None``
                to clear / unset.
        """
        self._persist_policy = policy

    def _should_persist_row(
        self,
        data_type: PersistDataType,
        exchange: AllExchange,
        native_symbol: str,
    ) -> bool:
        """Return ``True`` when the row should land on the DB writer queue.

        Wraps :meth:`MarketPersistPolicy.should_persist` with a rate-
        limited drop counter so operators can monitor how many rows
        the policy filters out per exchange + data type. Missing
        policy degrades to "allow all" so legacy paths stay green.

        Args:
            data_type: ``"ticks"``, ``"trades"``, or ``"candles"``.
            exchange: Source exchange for the row.
            native_symbol: Native symbol associated with the row.

        Returns:
            ``True`` when the row should be persisted; ``False`` when
            the policy filtered it out (DB write is skipped, ZMQ
            publish already happened upstream).
        """
        policy = self._persist_policy
        if policy is None:
            return True
        if policy.should_persist(exchange, data_type, native_symbol):
            return True
        self._record_persist_skip(exchange, data_type)
        return False

    def _verify_persist_policy_safety_rail(self, process_name: str) -> None:
        """Refuse to start if wildcard auto mode has no persistence candidates.

        Hard-fails publisher startup when every condition holds at
        once for any data type the publisher emits — a misconfig that
        would silently drop every market-data write while pretending to
        be operating normally:

        1. ``parameters.symbols`` is the literal wildcard ``["*"]``.
        2. The policy mode for ``(exchange, data_type)`` is ``"auto"``.
        3. The auto base for the exchange and data type is empty.
        4. The ``market_persist_extra`` overlay for ``(exchange, data_type)``
           is also empty.

        Each data type is checked independently; the first failure
        raises ``RuntimeError`` so the operator sees the exact
        ``(exchange, data_type)`` that needs configuration. The check
        is skipped when a policy has not been injected (legacy / test
        / standalone subprocess paths).

        Args:
            process_name: Process name for the error message.

        Raises:
            RuntimeError: When the four conditions all hold.
        """
        policy = self._persist_policy
        if policy is None:
            return
        if self._input_symbols != ["*"]:
            return
        exchange = self._get_exchange_name()
        for data_type in _DATA_TYPES_FOR_RAIL:
            mode = policy.mode_for(exchange, data_type)
            if mode != "auto":
                continue
            extra_set = policy.extra_for(exchange, data_type)
            if policy.auto_pairs_for(exchange, data_type) or extra_set:
                continue
            raise RuntimeError(
                f"Publisher {process_name} configured with wildcard symbols but "
                f"persist policy resolves to zero instruments for {exchange}/{data_type}. "
                f"Either narrow parameters.symbols, add a scope grant, set "
                f"mode=explicit with an exchanges allowlist, or populate "
                f"market_persist_extra[{data_type}][{exchange}]."
            )

    def _record_persist_skip(self, exchange: AllExchange, data_type: PersistDataType) -> None:
        """Increment + rate-limit log the ``persist_skipped_total`` counter."""
        key = (str(exchange), data_type)
        counters = self._persist_skipped_counters.setdefault(key, [0.0, 0.0])
        counters[0] += 1
        now = monotonic()
        if now - counters[1] >= _PERSIST_SKIPPED_LOG_INTERVAL_S:
            logger.info(
                "persist_skipped_total exchange={} data_type={} count={} window_s={:.1f}",
                exchange,
                data_type,
                int(counters[0]),
                now - counters[1],
            )
            counters[0] = 0.0
            counters[1] = now

    def _record_trade_dedup_drop(self, exchange: MarketDataExchange) -> None:
        """Increment and rate-limit the obligated trade dedup drop counter."""
        label = str(exchange)
        counters = self._trade_dedup_drop_counters.setdefault(label, [0.0, 0.0])
        counters[0] += 1
        now = monotonic()
        if now - counters[1] < _TRADE_DEDUP_DROP_LOG_INTERVAL_S:
            return
        logger.info(
            "trade_dedup_dropped_total exchange={} count={} window_s={:.1f}",
            label,
            int(counters[0]),
            now - counters[1],
        )
        counters[0] = 0.0
        counters[1] = now

    def _record_trade_missing_executed_at_drop(self, trade_msg: TradeData) -> None:
        """Increment and rate-limit the missing execution-time drop counter.

        Args:
            trade_msg: Published trade that cannot be persisted without executed_at.
        """
        label = str(trade_msg.exchange)
        counters = self._trade_missing_executed_at_drop_counters.setdefault(label, [0.0, 0.0])
        counters[0] += 1
        now = monotonic()
        if now - counters[1] < _TRADE_MISSING_EXECUTED_AT_DROP_LOG_INTERVAL_S:
            return
        logger.error(
            "trade_missing_executed_at_dropped_total exchange={} symbol={} "
            "trade_id={} count={} window_s={:.1f}",
            label,
            trade_msg.instrument,
            trade_msg.trade_id,
            int(counters[0]),
            now - counters[1],
        )
        counters[0] = 0.0
        counters[1] = now

    @abstractmethod
    def _create_exchange_client(self) -> T:
        """Create and return the exchange client instance.

        Returns:
            Configured exchange client for the specific exchange.
        """
        ...

    @abstractmethod
    def _get_exchange_name(self) -> AllExchange:
        """Return the name identifier for the exchange.

        Returns:
            Exchange name used in topics and logging.
        """
        ...

    @abstractmethod
    def _validate_symbols(self, symbols: list[str]) -> list[str]:
        """Validate and filter symbols for the exchange.

        Args:
            symbols: List of symbols to validate.

        Returns:
            List of valid symbols accepted by the exchange.
        """
        ...

    def _invalidate_symbol_cache(self) -> None:
        """Trigger cache invalidation for symbol mapper."""
        SymbolMapperService.get_instance().trigger_cache_invalidation(fail_fast=False)

    def _get_process_name(self) -> str:
        """Return the process name for log context.

        Override for multi-instance publishers (e.g. paper per-source).

        Returns:
            Process name string used in logging and heartbeats.
        """
        return f"pub:{self._get_exchange_name()}"

    def _log_capability_exclusions(self, exchange_name: AllExchange) -> None:
        """Log the once-per-startup market-data capability exclusion summary.

        Only wildcard publishers (``self._input_symbols == ["*"]``) report
        exclusions: a wildcard publisher subscribes the full market-data
        universe, so symbols whose capability row carries
        ``can_market_data = False`` are genuinely withheld from a universe the
        operator asked to cover in full. An explicit-symbol publisher only
        subscribes its own list, so the "excluded from the subscribed
        universe" concept does not apply and must stay quiet. When there are
        exclusions, one INFO line reports the counts and one DEBUG line lists
        the sorted excluded native symbols. Nothing is logged when there are
        no exclusions so healthy startups stay quiet.

        Args:
            exchange_name: Resolved exchange identifier used for the lookup
                and the log line.

        Returns:
            None.
        """
        if self._input_symbols != ["*"]:
            return
        included, excluded = get_market_data_capability_exclusions(exchange_name)
        if not excluded:
            return
        logger.info(
            "{}: {} symbol(s) excluded from market data by capability "
            "(can_market_data=False); {} included",
            exchange_name,
            len(excluded),
            len(included),
        )
        logger.debug("{}: market-data-excluded symbols: {}", exchange_name, excluded)

    async def _maybe_init_egress_pool(self, settings_service: SettingsService) -> None:
        """Load public policy and initialize publisher VPN routes when enabled.

        The egress pool is a process-local singleton; the API/coordinator
        process initializes its own, but feed publishers run in separate
        subprocesses, so each must initialize the pool here for the Kraken
        connect shim and Walutomat's pooled HTTP transport to route through the
        configured tunnels. The dev-only public direct opt-in is loaded
        independently of ``feed_egress_enabled``.

        Args:
            settings_service: The publisher's initialized settings service.

        Returns:
            None.
        """
        if not self.settings.feed_egress_enabled:
            initialize_public_egress_policy(settings_service)
            return
        await safely_initialize_egress_pool(settings_service)
        logger.info(
            f"{self._get_process_name()}: egress pool initialization attempted "
            "(feed_egress_enabled) — confirm public VPN routing via `ss`"
        )

    def _start_egress_snapshot_publisher(self, process_name: str) -> None:
        """Start egress snapshot publishing when this process owns a pool.

        Args:
            process_name: Existing publisher process label used for logging.
        """
        if get_egress_pool() is None or self.msg_publisher is None:
            return
        publisher = EgressSnapshotPublisher(
            container=resolve_egress_container_id(process_name),
            publisher=self.msg_publisher,
            interval_seconds=self.settings.zmq_heartbeat_interval_ms / 1000.0,
        )
        publisher.start()
        self._egress_snapshot_publisher = publisher

    async def _stop_egress_snapshot_publisher(self) -> None:
        """Stop the egress snapshot publisher if it was started."""
        publisher = self._egress_snapshot_publisher
        self._egress_snapshot_publisher = None
        if publisher is None:
            return
        await publisher.stop()

    async def _configure_candle_consumers(
        self, symbols_to_subscribe: list[str], tasks: list[asyncio.Task[None]]
    ) -> list[str]:
        """Given runtime settings, when starting, then configure candle consumers.

        Args:
            symbols_to_subscribe: Symbols selected after exchange connection limits.
            tasks: Mutable startup task list that receives any flush tasks.

        Returns:
            Candle timeframes that should get supervised consumer tasks.

        Raises:
            Exception: Propagates restart-seed repository failures unchanged.
        """
        timeframes = self.settings.timeframes
        higher_timeframes = [timeframe for timeframe in timeframes if timeframe != "1m"]
        supported_higher = [tf for tf in higher_timeframes if tf in SUPPORTED_SYNTHESIS_TIMEFRAMES]
        self._candle_aggregator = None
        self._candle_seed_as_of = None
        self._minute_emitter = self._create_minute_emitter()
        if supported_higher:
            return await self._configure_synthesized_candle_consumers(
                symbols_to_subscribe, higher_timeframes, supported_higher, tasks
            )
        return self._configure_native_candle_consumers(timeframes)

    async def _configure_synthesized_candle_consumers(
        self,
        symbols_to_subscribe: list[str],
        higher_timeframes: list[str],
        supported_higher: list[str],
        tasks: list[asyncio.Task[None]],
    ) -> list[str]:
        """Given higher timeframes, when synthesis is enabled, then start its support.

        Args:
            symbols_to_subscribe: Symbols selected after exchange connection limits.
            higher_timeframes: Configured timeframes above ``1m``.
            supported_higher: Higher timeframes supported by the aggregator.
            tasks: Mutable startup task list that receives the optional flush task.

        Returns:
            The native ``1m`` consumer timeframe required for synthesis.

        Raises:
            Exception: Propagates restart-seed repository failures unchanged.
        """
        unsupported = [tf for tf in higher_timeframes if tf not in SUPPORTED_SYNTHESIS_TIMEFRAMES]
        if unsupported:
            logger.warning(
                f"{self.__class__.__name__}: configured timeframes {unsupported} are not "
                f"synthesizable and will NOT be published (supported higher TFs: "
                f"{sorted(SUPPORTED_SYNTHESIS_TIMEFRAMES)})"
            )
        native_replaced = [tf for tf in supported_higher if tf in self._native_candle_timeframes()]
        if native_replaced:
            logger.warning(
                f"{self.__class__.__name__}: synthesizing {native_replaced} from the 1m stream "
                f"INSTEAD of the venue-native OHLC feed (intentional per the synthesize-from-1m "
                f"design; the rolled-up VWAP/trades approximate the native bar)"
            )
        forward_fill = self.settings.candle_forward_fill and self._supports_forward_fill()
        if self.settings.candle_forward_fill and not self._supports_forward_fill():
            logger.warning(
                f"{self.__class__.__name__}: candle_forward_fill is set but this venue is not a "
                f"continuous-corpus feed — forward-fill is forced OFF (it would manufacture bars "
                f"the strategy was never validated on)"
            )
        flush_grace = self._candle_flush_grace_seconds()
        if self._publishes_during_candle_seed():
            seed_as_of = datetime.now(UTC)
            self._candle_seed_as_of = seed_as_of
            self._candle_aggregator = DeferredCandleAggregator(
                supported_higher,
                seed_cutoff=CandleAggregator._floor(seed_as_of, 60),
                live_epoch=seed_as_of,
                forward_fill=forward_fill,
                flush_grace_seconds=flush_grace,
            )
            self._configure_candle_grid(self._candle_aggregator)
        else:
            self._candle_aggregator = CandleAggregator(
                supported_higher, forward_fill=forward_fill, flush_grace_seconds=flush_grace
            )
            self._configure_candle_grid(self._candle_aggregator)
            await self._seed_aggregator_from_db(
                symbols_to_subscribe, supported_higher, datetime.now(UTC)
            )
            self._candle_aggregator.set_live_epoch(self._candle_live_epoch())
        self._voided_candle_windows.clear()
        self._candle_repair_loop_task = asyncio.create_task(
            self._candle_repair_loop(self._get_data_exchange())
        )
        tasks.append(self._candle_repair_loop_task)
        if (
            self._candle_aggregator.forward_fill
            or self._candle_aggregator.requires_full_grid()
            or self._seals_closed_sessions()
        ):
            self._candle_flush_loop_task = asyncio.create_task(
                self._candle_flush_loop(self._get_data_exchange())
            )
            tasks.append(self._candle_flush_loop_task)
        return ["1m"]

    def _configure_native_candle_consumers(self, timeframes: list[str]) -> list[str]:
        """Given configured timeframes, when no synthesis runs, then select native feeds.

        Args:
            timeframes: Configured candle timeframes.

        Returns:
            Timeframes supported by the exchange's native candle stream.

        Raises:
            This helper does not raise directly.
        """
        stream_timeframes = self._candle_stream_timeframes()
        candle_consumer_timeframes = [tf for tf in timeframes if tf in stream_timeframes]
        dropped = [tf for tf in timeframes if tf not in stream_timeframes]
        if dropped:
            logger.warning(
                f"{self.__class__.__name__}: timeframes {dropped} are neither natively "
                f"subscribable nor synthesized by this publisher and will NOT be published "
                f"(native: {sorted(stream_timeframes)})"
            )
        return candle_consumer_timeframes

    def _start_native_finalizer_if_needed(
        self, candle_consumer_timeframes: list[str], tasks: list[asyncio.Task[None]]
    ) -> None:
        """Given candle consumers, when live candles run, then start finalization.

        Args:
            candle_consumer_timeframes: Candle timeframes selected for consumption.
            tasks: Mutable startup task list that receives the finalizer task.

        Returns:
            None.

        Raises:
            This helper does not raise directly.
        """
        self._consumes_native_candles = bool(candle_consumer_timeframes)
        self._native_finalizer = None
        if self._consumes_native_candles:
            self._persist_intermediate_candles = self.settings.persist_intermediate_candles
            self._native_finalizer = NativeCandleFinalizer(
                persist_intermediate=self._persist_intermediate_candles,
                flush_grace_seconds=self._candle_flush_grace_seconds(),
            )
            self._native_finalize_flush_task = asyncio.create_task(
                self._native_finalize_flush_loop(self._get_data_exchange())
            )
            tasks.append(self._native_finalize_flush_task)

    def _start_trade_tasks_if_supported(
        self, symbols_to_subscribe: list[str], tasks: list[asyncio.Task[None]], process_name: str
    ) -> None:
        """Given selected symbols, when trades are supported, then start trade tasks.

        Args:
            symbols_to_subscribe: Symbols selected after exchange connection limits.
            tasks: Mutable startup task list that receives trade tasks.
            process_name: Log label for this publisher process.

        Returns:
            None.

        Raises:
            This helper does not raise directly.
        """
        if self._supports_public_trades():
            self._trade_consumer_task = asyncio.create_task(
                self._supervise_consumer("trade", partial(self._trade_loop, symbols_to_subscribe))
            )
            tasks.append(self._trade_consumer_task)
            self._trade_writer_task = asyncio.create_task(self._trade_writer_loop())
            tasks.append(self._trade_writer_task)
        else:
            logger.info(f"{process_name}: Trade loop disabled (exchange has no public trade feed)")

    def _symbols_for_trade_loop(self, symbols: list[str]) -> list[str]:
        """Return symbols that should be subscribed by the trade loop.

        Args:
            symbols: Symbols selected for this publisher instance.

        Returns:
            Symbols to pass into the exchange client's trade subscription.
        """
        return symbols

    async def _connect_broker_and_exchange(self, process_name: str) -> None:
        """Open the broker sockets, then connect the exchange client.

        Args:
            process_name: Process name used in log messages.
        """
        self.context = zmq.asyncio.Context()
        raw_pub_socket = self.context.socket(zmq.PUB)
        apply_hwm(raw_pub_socket, sndhwm=HWM_MARKET_DATA)
        raw_pub_socket.connect(self.pub_endpoint)
        self.publisher = ValidatedPublisher(raw_pub_socket)
        self.msg_publisher = MessagePublisher(self.publisher, self._tracker)
        logger.info(f"{process_name}: Connected to broker: {self.pub_endpoint}")
        raw_sub_socket = self.context.socket(zmq.SUB)
        raw_sub_socket.connect(self.settings.zmq_broker_xpub)
        self.subscriber = ValidatedSubscriber(raw_sub_socket)
        self.subscriber.subscribe("system.symbol_aliases")
        self.subscriber.subscribe("system.settings")
        logger.info(
            f"{process_name}: Subscribed to system.symbol_aliases, system.settings from "
            f"{self.settings.zmq_broker_xpub}"
        )
        self._exchange_client = self._create_exchange_client()
        self._public_egress_watchdog_since = await connect_publisher_exchange(self._exchange_client)
        self._exchange_client.start_health_loop()
        logger.info(f"{process_name}: Exchange client connected (anonymous, public data)")

    def _release_zmq_resources(self) -> None:
        """Destroy the context with every socket it owns and clear the references.

        ``destroy(linger=0)`` also closes a socket that was never wrapped. With
        ``term()`` such a socket would block the event loop for good, and so
        would a context left for the garbage collector to terminate. The
        references go last: a socket collected earlier would close with its own
        linger and could block in the same way.
        """
        if self.context is not None:
            self.context.destroy(linger=0)
            self.context = None
        self.publisher = None
        self.msg_publisher = None
        self.subscriber = None

    async def start(self) -> None:
        """Start the publisher service and connect to exchange.

        A start that fails or is cancelled before ``running`` is set releases
        its ZMQ context and exchange client here, and a publisher that crashes
        later stops itself. The process launcher does not call :meth:`stop` in
        either case, so a restart loop would otherwise leak them every time.
        """
        exchange_name = self._get_exchange_name()
        process_name = self._get_process_name()
        set_log_context(process_name)
        if self.running:
            logger.warning(f"{process_name}: Already running")
            return
        self._log_capability_exclusions(exchange_name)
        bootstrap_settings = get_settings()
        settings_service = await get_settings_service(
            bootstrap_settings.db_url,
            bootstrap_settings.zmq_broker_xsub,
        )
        self.settings = get_settings_with_service(settings_service)
        logger.info(f"{process_name}: AppSettings initialized with database access")
        await self._maybe_init_egress_pool(settings_service)
        self._candle_batch_max_rows = self.settings.write_buffer_candle_max_rows
        self._tick_batch_max_rows = self.settings.write_buffer_tick_max_rows
        self._trade_batch_max_rows = self.settings.write_buffer_trade_max_rows
        self._batch_max_age_s = self.settings.write_buffer_flush_ms / 1000.0
        self.repository = get_repository(self.settings.db_url)
        self._candle_id_cache = await self.repository.get_latest_candle_ids(as_of=datetime.now(UTC))
        logger.info(
            f"{process_name}: Loaded candle ID cache with {len(self._candle_id_cache)} entries"
        )
        max_symbols = self._get_max_symbols_per_connection()
        if len(self.symbols) > max_symbols > 0:
            logger.warning(
                f"{process_name} has {len(self.symbols)} symbols, but "
                f"{exchange_name} WebSocket limit is {max_symbols} symbols per connection. "
                f"Consider running multiple instances (first {max_symbols} symbols will be used)."
            )
        self._verify_persist_policy_safety_rail(process_name)
        try:
            await self._connect_broker_and_exchange(process_name)
        except BaseException:
            self._release_zmq_resources()
            await self._disconnect_failed_client(process_name)
            raise
        self.running = True
        tasks: list[asyncio.Task[None]] = []
        try:
            await self._run_feed_tasks(process_name, max_symbols, tasks)
        except Exception:
            if self.running:
                await self._release_after_crash(process_name, tasks)
            raise

    async def _run_feed_tasks(
        self, process_name: str, max_symbols: int, tasks: list[asyncio.Task[None]]
    ) -> None:
        """Start every feed loop and wait until one of them fails or all end.

        Args:
            process_name: Process name used in log messages.
            max_symbols: Venue limit on symbols per connection; 0 = unlimited.
            tasks: Filled with each started task, so that a failed start or run
                can end the ones that are still running.
        """
        tasks.append(asyncio.create_task(self._heartbeat_loop()))
        tasks.append(asyncio.create_task(self._symbol_aliases_loop()))
        self._feed_health_loop_task = asyncio.create_task(self._feed_health_flush_loop())
        tasks.append(self._feed_health_loop_task)
        self._start_egress_snapshot_publisher(process_name)
        symbols_to_subscribe = self._resolve_subscription_symbols(max_symbols)
        candle_consumer_timeframes = await self._configure_candle_consumers(
            symbols_to_subscribe, tasks
        )
        self._start_native_finalizer_if_needed(candle_consumer_timeframes, tasks)
        self._candle_consumer_tasks = [
            asyncio.create_task(
                self._supervise_consumer(
                    f"candle:{timeframe}",
                    partial(self._candle_loop, symbols_to_subscribe, timeframe),
                )
            )
            for timeframe in candle_consumer_timeframes
        ]
        tasks.extend(self._candle_consumer_tasks)
        self._candle_writer_task = asyncio.create_task(self._candle_writer_loop())
        tasks.append(self._candle_writer_task)
        aggregator = self._candle_aggregator
        seed_as_of = self._candle_seed_as_of
        if isinstance(aggregator, DeferredCandleAggregator) and seed_as_of is not None:
            self._candle_seed_task = asyncio.create_task(
                self._complete_deferred_candle_seed(aggregator, symbols_to_subscribe, seed_as_of)
            )
            tasks.append(self._candle_seed_task)
        self._tick_consumer_task = asyncio.create_task(
            self._supervise_consumer("tick", partial(self._tick_loop, symbols_to_subscribe))
        )
        tasks.append(self._tick_consumer_task)
        self._tick_writer_task = asyncio.create_task(self._tick_writer_loop())
        tasks.append(self._tick_writer_task)
        self._start_trade_tasks_if_supported(symbols_to_subscribe, tasks, process_name)
        self._extra_background_tasks = await self._start_extra_background_tasks(
            symbols_to_subscribe
        )
        self._start_quote_funding_capture(self._extra_background_tasks)
        tasks.extend(self._extra_background_tasks)
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            logger.info(f"{process_name}: Tasks cancelled")
            raise

    async def _release_after_crash(
        self, process_name: str, tasks: list[asyncio.Task[None]]
    ) -> None:
        """Stop a crashed publisher before its error reaches the launcher.

        The launcher builds a new instance after a crash and never stops the old
        one, whose other loops and sockets would stay next to the new ones. The
        normal stop drains the queued rows first. It can wait without end for a
        writer that is stuck or has died, and some of its drain steps swallow a
        cancellation, so it gets a deadline and is then cancelled step by step.
        Other steps pass the cancellation on and end the stop before it
        disconnects the exchange client, so that is done here if it is left.

        Args:
            process_name: Process name used in log messages.
            tasks: Every feed task that was started.
        """
        stopping = asyncio.create_task(self.stop())
        try:
            await asyncio.wait({stopping}, timeout=_CRASH_DRAIN_TIMEOUT_S)
            if not stopping.done():
                logger.warning(
                    f"{process_name}: Drain after a crash exceeded {_CRASH_DRAIN_TIMEOUT_S:.0f}s; "
                    f"abandoned rows: ticks={self._tick_write_queue.qsize()} "
                    f"candles={self._candle_write_queue.qsize()} "
                    f"trades={self.pending_trade_write_rows()}"
                )
                await self._cancel_stuck_stop(stopping, tasks)
        finally:
            for task in (stopping, *tasks):
                task.cancel()
            self._release_zmq_resources()
        await asyncio.wait({stopping, *tasks}, timeout=_CRASH_CANCEL_STEP_S)
        await self._disconnect_failed_client(process_name)
        if stopping.done() and not stopping.cancelled() and (error := stopping.exception()):
            logger.warning(f"{process_name}: Stop after a crash failed: {error!r}")

    async def _cancel_stuck_stop(
        self, stopping: asyncio.Task[None], tasks: list[asyncio.Task[None]]
    ) -> None:
        """Cancel the feed tasks and then each step on which the stop still waits."""
        for task in tasks:
            task.cancel()
        for _ in range(_CRASH_CANCEL_ATTEMPTS):
            stopping.cancel()
            await asyncio.wait({stopping}, timeout=_CRASH_CANCEL_STEP_S)
            if stopping.done():
                return

    async def _disconnect_failed_client(self, process_name: str) -> None:
        """Disconnect the exchange client that a failed start or stop left, within a deadline."""
        client = self._exchange_client
        self._exchange_client = None
        if client is None:
            return
        try:
            async with asyncio.timeout(_FAILED_START_DISCONNECT_TIMEOUT_S):
                await client.disconnect()
        except Exception as exc:
            logger.warning(f"{process_name}: Disconnect after a failure failed: {exc!r}")

    async def stop(self) -> None:
        """Stop the publisher service and disconnect from exchange.

        Shutdown ordering:

        1. Flip ``self.running = False`` so every loop sees the stop
           signal at its next checkpoint.
        2. Await the tick consumer task so no new rows enter the writer
           queue while we drain.
        3. ``await self._tick_write_queue.join()`` blocks until every
           queued row has been matched by a ``task_done()`` call —
           safe now because the consumer task is done, no new puts will
           happen, and the writer's drain guard keeps it running until
           the queue is empty.
        4. Await the writer task so the final batch flushes and the
           coroutine returns cleanly.
        5. Existing exchange/publisher/subscriber/context disposal as
           before.

        The early-return guard is keyed on ``running`` AND the absence
        of any writer task / non-empty queue so a partially-initialised
        publisher (e.g. start failure during setup) still gets a chance
        to drain.
        """
        if (
            not self.running
            and not self._has_pending_writer_shutdown()
            and not self._recovery_tasks
            and not self._extra_background_tasks
        ):
            return
        self.running = False
        self._candle_shutdown_repair_drain_active = self._candle_writer_can_drain()
        try:
            recovery_tasks = list(self._recovery_tasks)
            for task in recovery_tasks:
                task.cancel()
            if recovery_tasks:
                await asyncio.gather(*recovery_tasks, return_exceptions=True)
                self._recovery_tasks.difference_update(recovery_tasks)
            if self._exchange_client is not None:
                await self._exchange_client.stop_health_loop()
            await self._stop_egress_snapshot_publisher()
            await self._stop_feed_health_loop()
            await self._stop_extra_background_tasks()
            await self._stop_tick_pipeline()
            await self._stop_candle_pipeline()
            await self._stop_trade_pipeline()
            await self._close_runtime_resources()
            exchange_name = self._get_exchange_name()
            logger.info(f"{exchange_name}_feed_publisher: Stopped")
        finally:
            self._candle_shutdown_repair_drain_active = False

    def _resolve_subscription_symbols(self, max_symbols: int) -> list[str]:
        """Apply the venue connection limit and start per-symbol lag tracking.

        The limit is applied to ``self.symbols`` ITSELF, not to a private copy.
        The tail beyond a venue's per-connection limit is never subscribed and
        can therefore never deliver, so reporting it in the heartbeat's
        ``symbols``/``symbol_count`` claimed a subscription that does not
        exist, and seeding it would have manufactured permanent, unfixable lag
        for a state that is a configuration decision rather than a fault. The
        truncation is already logged as a WARNING at start (with the advice to
        run multiple instances), which is the honest signal for it; after this
        the heartbeat describes only what is actually subscribed, and every
        symbol it names is one whose lag means something.

        Args:
            max_symbols: Venue limit on symbols per connection; 0 = unlimited.

        Returns:
            The symbols this publisher will actually subscribe, which is
            ``self.symbols`` itself.
        """
        if 0 < max_symbols < len(self.symbols):
            self.symbols = self.symbols[:max_symbols]
        self._seed_symbol_lag_baseline(self.symbols)
        return self.symbols

    def _seed_symbol_lag_baseline(self, symbols: list[str]) -> None:
        """Seed ``_last_data_timestamps`` at subscribe time for each symbol.

        Without this seed a symbol that has NEVER delivered has no entry, and
        :meth:`_compute_max_lag_ms` falls back to the FEED-level dark interval
        for it - which is near zero on a busy feed. A permanently dark symbol
        on a venue whose other symbols are healthy would therefore report
        healthy lag forever after any process restart, which is precisely the
        state a restart produces. Seeding at subscribe time makes the reported
        lag the time since subscription until real data arrives, so a
        never-delivering symbol surfaces as real, growing lag.

        The wildcard sentinel is never seeded under its own name: ``"*"`` is a
        subscribe-all request, never a delivery key (deliveries arrive under
        concrete native symbols), so an entry keyed ``"*"`` would manufacture
        unbounded lag on a perfectly healthy subscribe-all feed. It is instead
        expanded through :meth:`_wildcard_symbol_universe`, so on a venue that
        can name its universe at this point the never-delivered pairs are
        seeded too. ``setdefault`` keeps an already-observed timestamp, so a
        re-seed can never rewind a symbol's real freshness.

        Args:
            symbols: The symbols selected for this publisher's subscription.

        Returns:
            None.
        """
        seeded_at_ms = datetime.now(UTC).timestamp() * 1000
        for symbol in self._expand_seed_symbols(symbols):
            self._last_data_timestamps.setdefault(symbol, seeded_at_ms)

    def _expand_seed_symbols(self, symbols: list[str]) -> list[str]:
        """Resolve a subscription list into the concrete symbols to seed.

        Args:
            symbols: The symbols selected for this publisher's subscription,
                possibly containing the subscribe-all sentinel.

        Returns:
            Concrete symbols only; the sentinel is replaced by the venue's
            universe and contributes nothing when that universe is unknown.
        """
        resolved: list[str] = []
        for symbol in symbols:
            if symbol != _WILDCARD_SYMBOL:
                resolved.append(symbol)
                continue
            resolved.extend(self._wildcard_symbol_universe())
        return resolved

    def _wildcard_symbol_universe(self) -> list[str]:
        """Return the concrete symbols a wildcard subscription covers.

        A venue whose publisher forwards ``"*"`` verbatim (Kraken spot,
        Walutomat) never names its universe in ``self.symbols``, so nothing
        downstream can tell a pair that has gone dark from a pair that was
        never expected. This hook is the seam that lets a venue name it at
        SEED time - after :meth:`start` has created and connected the exchange
        client, which is when a venue like Walutomat first knows its pair
        list - without changing what is actually subscribed. Publishers that
        expand the wildcard inside ``_validate_symbols`` (Kraken Futures,
        Kraken Equities) already have concrete symbols and need nothing here.

        The base returns nothing, which reproduces the previous behaviour
        exactly: the sentinel is skipped and lag falls back to the feed-level
        figure. That is deliberate for Kraken spot, whose ~1900-symbol
        universe would turn one dark low-volume pair into a permanently
        degraded feed reading.

        Returns:
            Concrete native symbols behind the sentinel; empty when this
            publisher cannot resolve it.
        """
        return []

    async def _start_extra_background_tasks(
        self, symbols_to_subscribe: list[str]
    ) -> list[asyncio.Task[None]]:
        """Start subclass-owned background tasks after the standard pipelines.

        Args:
            symbols_to_subscribe: The symbols selected for this publisher
                connection after venue-level limits have been applied.

        Returns:
            Background tasks that should join the main gather and be cancelled
            during stop. The base implementation has no extra work.
        """
        completed: asyncio.Future[list[asyncio.Task[None]]] = (
            asyncio.get_running_loop().create_future()
        )
        completed.set_result([])
        return await completed

    def _start_quote_funding_capture(self, tasks: list[asyncio.Task[None]]) -> None:
        """Enable passive quote sampling on the two live Kraken publishers only."""
        exchange = self._get_exchange_name()
        if exchange not in (ExchangeEnum.KRAKEN, ExchangeEnum.KRAKEN_FUTURES):
            return
        if self.settings.kraken_quote_funding_capture_enabled is not True:
            return
        capture = KrakenQuoteFundingCapture(
            self._require_repository(), is_perpetual=exchange == ExchangeEnum.KRAKEN_FUTURES
        )
        self._quote_funding_capture = capture
        tasks.append(asyncio.create_task(capture.run(), name="kraken-quote-funding-capture"))

    def _reset_quote_funding_capture(self) -> None:
        """Fence the sampler from observations that predate a detected feed break."""
        if self._quote_funding_capture is not None:
            self._quote_funding_capture.reset(datetime.now(UTC))

    async def _stop_extra_background_tasks(self) -> None:
        """Cancel and await subclass-owned background tasks.

        Returns:
            None.
        """
        self._quote_funding_capture = None
        for task in self._extra_background_tasks:
            task.cancel()
        await self._await_shutdown_tasks(self._extra_background_tasks)
        self._extra_background_tasks = []

    def _has_pending_writer_shutdown(self) -> bool:
        """Return whether stop should drain a partially initialised writer."""
        return (
            self._writer_shutdown_pending(self._tick_writer_task, self._tick_write_queue)
            or self._writer_shutdown_pending(self._candle_writer_task, self._candle_write_queue)
            or self._writer_shutdown_pending(self._trade_writer_task, self._trade_write_queue)
        )

    def _writer_shutdown_pending(
        self, task: asyncio.Task[None] | None, queue: _WriterQueue | None
    ) -> bool:
        """Return whether a writer task or queued rows remain during shutdown."""
        return task is not None or (queue is not None and not queue.empty())

    async def _await_shutdown_task(self, task: asyncio.Task[None] | None) -> None:
        """Await a shutdown task while preserving best-effort stop semantics."""
        if task is None:
            return
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task

    async def _await_shutdown_tasks(self, tasks: list[asyncio.Task[None]]) -> None:
        """Await shutdown tasks in start order."""
        for task in tasks:
            await self._await_shutdown_task(task)

    async def _join_shutdown_queue(self, queue: _WriterQueue | None) -> None:
        """Wait until a writer queue has matched every put with task_done."""
        if queue is None:
            return
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await queue.join()

    async def _stop_feed_health_loop(self) -> None:
        """Cancel and await the feed-health flush loop if running."""
        task = self._feed_health_loop_task
        if task is None:
            return
        task.cancel()
        await self._await_shutdown_task(task)
        self._feed_health_loop_task = None

    async def _stop_tick_pipeline(self) -> None:
        """Stop and drain the tick consumer and writer pipeline without deadlocking."""
        if self._tick_consumer_task is not None:
            self._tick_consumer_task.cancel()
        await self._await_shutdown_task(self._tick_consumer_task)
        self._tick_consumer_task = None
        await self._join_tick_shutdown_queue()
        await self._await_shutdown_task(self._tick_writer_task)
        self._tick_writer_task = None

    async def _join_tick_shutdown_queue(self) -> bool:
        """Join the tick writer queue without waiting behind a dead writer.

        Returns:
            True when the queue joined cleanly, False when the writer finished
            before draining remaining rows.
        """
        task = self._tick_writer_task
        queue = self._tick_write_queue
        if queue is None:
            return True
        if task is None or task.done():
            self._abandon_undrained_tick_rows("dead tick writer")
            return False
        join_task = asyncio.create_task(queue.join())
        done, pending = await asyncio.wait({join_task, task}, return_when=asyncio.FIRST_COMPLETED)
        if join_task in done:
            await join_task
            return True
        for pending_task in pending:
            pending_task.cancel()
            await self._await_shutdown_task(pending_task)
        self._abandon_undrained_tick_rows("tick writer exited before queue join")
        return False

    def _abandon_undrained_tick_rows(self, reason: str) -> None:
        """Drain and account for unpersisted tick rows left behind a dead writer."""
        abandoned: list[TickUpsertRow] = list(self._tick_writer_pending_batch)
        self._tick_writer_pending_batch.clear()
        while not self._tick_write_queue.empty():
            abandoned.append(self._tick_write_queue.get_nowait())
            self._tick_write_queue.task_done()
        if abandoned:
            self._tick_writer_telemetry.sync_bounds(
                str(self._get_exchange_name()), self._tick_write_queue.maxsize
            )
            self._tick_writer_telemetry.record_shutdown_abandonment(
                abandoned, self._resolve_tick_instrument_label, reason
            )

    async def _stop_candle_pipeline(self) -> None:
        """Stop and drain candle consumers, the flush loops, and the writer pipeline.

        Ordering is load-bearing: both flush loops and the consumers are stopped
        before the native finalizer is drained (so no concurrent ``observe`` /
        ``flush`` mutates its held state), and the drain runs BEFORE the writer
        queue is joined so ``join`` blocks until every drained final bar is
        written — draining after the join would silently lose every held ended
        bar on a clean shutdown.
        """
        self._candle_shutdown_repair_drain_active = self._candle_writer_can_drain()
        if self._candle_seed_task is not None:
            self._candle_seed_task.cancel()
        await self._await_shutdown_task(self._candle_seed_task)
        self._candle_seed_task = None
        self._candle_seed_as_of = None
        self._clear_deferred_seed_minute_writes()
        if self._candle_flush_loop_task is not None:
            self._candle_flush_loop_task.cancel()
        await self._await_shutdown_task(self._candle_flush_loop_task)
        self._candle_flush_loop_task = None
        if self._candle_repair_loop_task is not None:
            self._candle_repair_loop_task.cancel()
        await self._await_shutdown_task(self._candle_repair_loop_task)
        self._candle_repair_loop_task = None
        if self._native_finalize_flush_task is not None:
            self._native_finalize_flush_task.cancel()
        await self._await_shutdown_task(self._native_finalize_flush_task)
        self._native_finalize_flush_task = None
        for task in self._candle_consumer_tasks:
            task.cancel()
        await self._await_shutdown_tasks(self._candle_consumer_tasks)
        self._candle_consumer_tasks = []
        if self._native_finalizer is not None:
            drained = self._native_finalizer.drain(datetime.now(UTC))
            if drained and self._candle_writer_can_drain():
                self._enqueue_finalized_candles(
                    drained,
                    self._get_data_exchange(),
                    self._get_exchange_name(),
                )
            elif drained:
                self._warn_abandoned_shutdown_candle_writes("native finalizer drain", len(drained))
        try:
            joined = await self._join_candle_shutdown_queue()
            if joined and self._candle_writer_can_drain():
                await self._drain_candle_repairs_on_shutdown(self._get_data_exchange())
                await self._join_candle_shutdown_queue()
        finally:
            self._candle_shutdown_repair_drain_active = False
        self._abandon_remaining_candle_repairs()
        await self._await_shutdown_task(self._candle_writer_task)
        self._candle_writer_task = None

    def _candle_writer_can_drain(self) -> bool:
        """Return whether the candle writer task can consume shutdown enqueues.

        Returns:
            True when a candle writer task exists and has not completed.
        """
        task = self._candle_writer_task
        return task is not None and not task.done()

    async def _join_candle_shutdown_queue(self) -> bool:
        """Join the candle writer queue without waiting behind a dead writer.

        Returns:
            True when the queue joined, False when the writer finished first.
        """
        task = self._candle_writer_task
        queue = self._candle_write_queue
        if queue is None:
            return True
        if task is None or task.done():
            if not queue.empty():
                self._warn_abandoned_shutdown_candle_writes("dead candle writer", queue.qsize())
            return False
        join_task = asyncio.create_task(queue.join())
        done, pending = await asyncio.wait({join_task, task}, return_when=asyncio.FIRST_COMPLETED)
        if join_task in done:
            await join_task
            return True
        for pending_task in pending:
            pending_task.cancel()
            await self._await_shutdown_task(pending_task)
        self._warn_abandoned_shutdown_candle_writes(
            "candle writer exited before queue join", queue.qsize()
        )
        return False

    def _warn_abandoned_shutdown_candle_writes(self, reason: str, row_count: int) -> None:
        """Log shutdown candle rows that cannot be consumed by the writer.

        Args:
            reason: Human-readable reason the rows cannot be drained.
            row_count: Number of rows affected.
        """
        logger.warning(
            f"abandoned candle shutdown writes: reason={reason} rows={row_count}; "
            "higher-timeframe rows resync on the next correction or manual backfill"
        )

    async def _stop_trade_pipeline(self) -> None:
        """Stop and drain the trade consumer and writer pipeline."""
        if self._trade_consumer_task is not None:
            self._trade_consumer_task.cancel()
        await self._await_shutdown_task(self._trade_consumer_task)
        self._trade_consumer_task = None
        await self._join_shutdown_queue(self._trade_write_queue)
        await self._await_shutdown_task(self._trade_writer_task)
        self._trade_writer_task = None

    def pending_trade_write_rows(self) -> int:
        """Return queued plus retained in-flight trade rows not yet disposed.

        Returns:
            Number of trade rows still awaiting a durable disposition.
        """
        return self._trade_write_queue.qsize() + len(self._trade_writer_pending_batch)

    async def _close_runtime_resources(self) -> None:
        """Disconnect exchange and release ZMQ resources."""
        if self._exchange_client:
            await self._exchange_client.disconnect()
            self._exchange_client = None
        self._release_zmq_resources()

    def _supports_public_trades(self) -> bool:
        """Return whether this exchange provides a public trade feed.

        Override to False for exchanges that do not expose trade tape
        (e.g. Walutomat). When False, the trade loop is not started.

        Returns:
            True if the exchange supports public trade subscriptions.
        """
        return True

    async def _supervise_consumer(
        self,
        name: str,
        factory: Callable[[], Awaitable[None]],
    ) -> None:
        """Restart a consumer loop while the publisher is running."""
        while self.running:
            try:
                await factory()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self.running:
                    return
                logger.warning(
                    f"{self._get_exchange_name()}: consumer '{name}' raised {exc!r}; "
                    f"restarting in {_CONSUMER_RESTART_BACKOFF_S}s"
                )
            else:
                if not self.running:
                    return
                logger.warning(
                    f"{self._get_exchange_name()}: consumer '{name}' returned cleanly; "
                    f"restarting in {_CONSUMER_RESTART_BACKOFF_S}s"
                )
            await asyncio.sleep(_CONSUMER_RESTART_BACKOFF_S)

    def _get_liveness_recovery_threshold_s(self) -> int:
        """Return message-silence threshold before recovery is attempted."""
        return _LIVENESS_RECOVERY_THRESHOLD_S_DEFAULT

    def _candle_liveness_threshold_s(self) -> int:
        """Return native-candle silence threshold before recovery, or 0 to disable.

        The shared :attr:`_last_message_at` watchdog cannot see a dead native
        candle channel while ticks or trades keep flowing on the same socket
        (the 2026-06-18 kraken-spot ``ohlc:1m`` stall: trades alive ~21h, candles
        dark). Venues that receive 1m on a dedicated continuous native channel
        override this so a venue-wide candle silence triggers the same WS-restart
        recovery (which re-subscribes the dead channel). The base returns ``0``:
        trade-built / sparse venues already track candle liveness through trade
        liveness, so a separate guard would only false-fire.

        Returns:
            Seconds of venue-wide native-candle silence tolerated before a
            recovery is spawned, or ``0`` when the guard is disabled.
        """
        return 0

    def _suspend_candle_synthesis_across_break(self) -> None:
        """Re-arm the aggregator's live epoch around a feed break.

        Four call sites feed it. A break the liveness watchdog SEES drives
        two of them, and both are load-bearing:

        - When a stall is DETECTED, which disarms forward-fill immediately.
          Without it the process-scoped flush loop keeps carrying the pre-gap
          close for up to 2000 windows, manufacturing complete bars for
          minutes nobody observed. This is the severe half.
        - When recovery is CONFIRMED, which moves the epoch to the moment data
          actually resumed. Without it, a higher-TF window that opened while
          the feed was still dark would count as fully observed and could
          publish a truncated bar. Detection-time alone bounds the damage to
          one window per break; this closes it.

        The third is the venue SDK's own reconnect hook, and it fires for a
        break the watchdog never sees at all: the socket drops and returns on
        its own, messages resume, and no stall is ever detected — yet the gap
        is just as real and the carried close just as stale. That path calls
        this once, not twice, because there is no separate detection moment to
        call it from.

        The fourth is the forced WebSocket restart, which tears the socket down
        and rebuilds it. Detection has usually already re-armed the epoch by
        then, but not always close in time: reached through liveness recovery,
        attempts carry timeouts and backoff, so minutes can elapse between
        detection and teardown and any bucket opened in that span would
        otherwise count as trustworthy.

        A no-op when no aggregator exists (native-candle venues, or before
        synthesis is configured), so every venue can call it unconditionally.
        """
        self._suspend_aggregator_across_break(self._feed_break_resume_at())

    def _suspend_aggregator_across_break(self, resumed_at: datetime) -> None:
        """Re-arm only the aggregator's live epoch, without any venue-side reset.

        The discard path of the trade-built stream calls this directly: its
        builder is kept, so the venue override's builder reset must not run.

        Args:
            resumed_at: Instant from which live minutes are whole again.
        """
        aggregator = self._candle_aggregator
        if aggregator is None:
            return
        voided = [
            _CandleRepairKey(symbol, timeframe, begin)
            for symbol, timeframe, begin in aggregator.suspend_across_feed_break(resumed_at)
        ]
        self._recover_voided_candle_windows(voided)

    def _recover_voided_candle_windows(self, voided: list[_CandleRepairKey]) -> None:
        """Arrange recovery of windows the live path lost to a feed break.

        Does nothing here: without an authoritative history of the missing
        minutes a lost window stays missing. A venue that has one overrides this.

        Args:
            voided: Windows the live path can no longer emit.
        """

    def _feed_break_resume_at(self) -> datetime:
        """Return the instant from which live minutes are whole again after a break.

        Returns:
            The current time; a venue that discards the interrupted minute
            overrides this with the next one.
        """
        return datetime.now(UTC)

    def _schedule_voided_candle_recoveries(self, voided: list[_CandleRepairKey]) -> None:
        """Queue the repair of each lost window for the moment it settles.

        The history catchup only queues windows that are closed when it commits,
        so a gap filled before the window's end would never be repaired. These
        repairs wait for the settled close instead, and their output is announced
        once, see :meth:`_announce_recovered_candle`. Symbols share one minute
        grid per window, because a break can void thousands of keys at once.

        Args:
            voided: Windows the live path can no longer emit.
        """
        now = datetime.now(UTC)
        self._voided_candle_windows = {
            key
            for key in self._voided_candle_windows
            if self._candle_window_age_s(key, now) < _RECOVERED_CANDLE_MAX_AGE_S
        }
        self._voided_candle_windows.update(voided)
        self._invalidate_candle_repair_plan()
        grace = self._candle_flush_grace_seconds()
        now_mono = monotonic()
        for key in voided:
            minutes = _window_minutes(key.window_begin, window_seconds(key.timeframe))
            self._schedule_seeded_incomplete_candle_repair_key(key, minutes, historical_only=True)
            pending = self._pending_candle_repairs.get(key)
            if pending is None:
                self._voided_candle_windows.discard(key)
                continue
            settles_at = now_mono + grace - self._candle_window_age_s(key, now)
            pending.retry_at = max(pending.retry_at, settles_at)

    @staticmethod
    def _candle_window_age_s(key: _CandleRepairKey, now: datetime) -> float:
        """Return the seconds since a window closed, negative while it is open.

        Args:
            key: Candle window.
            now: Current UTC time.

        Returns:
            Seconds elapsed since the window's end.
        """
        closed_at = key.window_begin + timedelta(seconds=window_seconds(key.timeframe))
        return (now - closed_at).total_seconds()

    def _voided_candle_window_is_current(self, key: _CandleRepairKey) -> bool:
        """Return whether a lost window is still news to live consumers.

        The age stays below the window's own width, so a later window of the
        series has not closed yet and the bus never steps backwards.

        Args:
            key: Repaired candle window.

        Returns:
            True for a lost, closed, unannounced window that is recent enough.
        """
        return self._voided_candle_announcement_expiry(key, datetime.now(UTC)) is not None

    def _voided_candle_announcement_expiry(
        self, key: _CandleRepairKey, now: datetime
    ) -> datetime | None:
        """Find the announcement deadline of a closed voided window that is still recent.

        Args:
            key: Candle window to check.
            now: UTC clock shared by the batch's priority decisions.

        Returns:
            The exclusive announcement deadline, or None outside the announcement window.
        """
        if key not in self._voided_candle_windows:
            return None
        width = window_seconds(key.timeframe)
        closed_at = key.window_begin + timedelta(seconds=width)
        expires_at = closed_at + timedelta(seconds=min(width, _RECOVERED_CANDLE_MAX_AGE_S))
        return expires_at if closed_at <= now < expires_at else None

    def _spawn_recovery(self, reason: str, *, require_candle_progress: bool = False) -> None:
        """Schedule a tracked liveness recovery task with deduplication.

        Args:
            reason: Human-readable trigger reason for log context.
            require_candle_progress: When True (a candle-channel stall), the
                recovery only counts as successful once a fresh NATIVE candle
                arrives, observed over the longer candle grace — trades alone
                must not declare the dead candle channel recovered.
        """
        if monotonic() - self._last_recovery_at < _MIN_RECOVERY_INTERVAL_S:
            return
        if self._recovery_lock.locked():
            return
        self._last_recovery_at = monotonic()
        self._suspend_candle_synthesis_across_break()
        self._mark_minute_feed_break()
        task = asyncio.create_task(
            self._run_recovery_under_lock(reason, require_candle_progress=require_candle_progress)
        )
        self._recovery_tasks.add(task)
        task.add_done_callback(self._recovery_tasks.discard)

    async def _run_recovery_under_lock(
        self, reason: str, *, require_candle_progress: bool = False
    ) -> None:
        """Persistently recover a stale feed under the recovery lock.

        Holds the publisher-level recovery lock for the whole recovery so
        only one recovery runs at a time (the heartbeat loop's repeated
        ``_spawn_recovery`` calls no-op while the lock is held). Each
        iteration rebuilds the venue connection via
        :meth:`_attempt_liveness_recovery`, then observes for fresh
        messages for up to ``_RECOVERY_PROGRESS_GRACE_S``. If data
        resumes the loop returns; otherwise it backs off with capped
        exponential jitter and tries again. The loop never abandons a
        dark feed on a timeout — it runs until messages resume or the
        publisher stops — so a multi-minute network outage no longer
        leaves the feed dark waiting for an operator. Each individual
        attempt is additionally bounded by ``_RECOVERY_ATTEMPT_TIMEOUT_S``
        so a wedged attempt (e.g. a replay stuck behind a blocked
        subscribe path) becomes a logged, retried failure instead of
        silently holding the recovery lock forever.

        Args:
            reason: Human-readable trigger reason for log context.
            require_candle_progress: When True, success additionally requires a
                fresh native candle (observed over the longer candle grace), so
                a candle-channel stall is not declared recovered by trade flow
                alone.

        Returns:
            None.

        Raises:
            asyncio.CancelledError: Propagated on shutdown so
                :meth:`stop` can join the recovery task cleanly.
        """
        async with self._recovery_lock:
            baseline = self._last_message_at
            candle_baseline = self._last_candle_msg_at if require_candle_progress else None
            backoff = _RECOVERY_BACKOFF_INITIAL_S
            attempt = 0
            while self.running and not self._public_egress_wait_active():
                attempt += 1
                attempt_ok = True
                try:
                    async with public_egress_timeout(_RECOVERY_ATTEMPT_TIMEOUT_S):
                        await self._attempt_liveness_recovery(reason)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    attempt_ok = False
                    logger.warning(
                        f"{self._get_exchange_name()}: recovery attempt {attempt} "
                        f"raised {exc!r} (reason={reason}); will retry"
                    )
                if attempt_ok and await self._await_recovery_progress(baseline, candle_baseline):
                    logger.info(
                        f"{self._get_exchange_name()}: feed recovered after {attempt} "
                        f"attempt(s) (reason={reason})"
                    )
                    self._suspend_candle_synthesis_across_break()
                    self._mark_minute_feed_break()
                    return
                await self._sleep_with_jitter(backoff)
                backoff = min(backoff * 2.0, _RECOVERY_BACKOFF_CAP_S)

    async def _await_recovery_progress(
        self, baseline: float, candle_baseline: float | None = None
    ) -> bool:
        """Observe for fresh messages after a recovery attempt.

        Args:
            baseline: ``_last_message_at`` captured when recovery started;
                progress means the feed advanced past this value.
            candle_baseline: When not None, ``_last_candle_msg_at`` captured at
                recovery start; success additionally requires a fresh native
                candle past it, observed over ``_CANDLE_RECOVERY_PROGRESS_GRACE_S``
                instead of the shorter message grace (the first candle only
                arrives at the next minute boundary).

        Returns:
            True as soon as the required watermarks advance past their
            baselines (data — and, when requested, a native candle — is
            flowing again), or False once the grace window elapses with no
            such progress.
        """
        grace = (
            _RECOVERY_PROGRESS_GRACE_S
            if candle_baseline is None
            else _CANDLE_RECOVERY_PROGRESS_GRACE_S
        )
        deadline = monotonic() + grace
        while self.running:
            if self._recovery_progress_made(baseline, candle_baseline):
                return True
            if monotonic() >= deadline:
                return False
            await asyncio.sleep(_RECOVERY_PROGRESS_POLL_S)
        return self._recovery_progress_made(baseline, candle_baseline)

    def _recovery_progress_made(self, baseline: float, candle_baseline: float | None) -> bool:
        """Return whether the watermarks required for recovery have advanced.

        Args:
            baseline: ``_last_message_at`` value captured at recovery start.
            candle_baseline: ``_last_candle_msg_at`` value captured at recovery
                start, or None when native-candle progress is not required.

        Returns:
            True when the message watermark advanced past ``baseline`` and,
            when ``candle_baseline`` is not None, the candle watermark advanced
            past it.
        """
        if self._last_message_at <= baseline:
            return False
        return candle_baseline is None or self._last_candle_msg_at > candle_baseline

    async def _sleep_with_jitter(self, seconds: float) -> None:
        """Sleep ``seconds`` with plus/minus ``_RECOVERY_JITTER_FRACTION`` jitter.

        Args:
            seconds: Base backoff duration before jitter is applied.

        Returns:
            None.
        """
        spread = seconds * _RECOVERY_JITTER_FRACTION
        jittered = seconds + random.uniform(-spread, spread)
        await asyncio.sleep(max(0.0, jittered))

    async def _attempt_liveness_recovery(self, reason: str) -> None:
        """Default liveness recovery hook used by publishers without recovery."""
        logger.error(
            f"{self._get_exchange_name()}: liveness exceeded ({reason}); "
            "no recovery handler configured"
        )
        await asyncio.sleep(0)

    def _get_max_symbols_per_connection(self) -> int:
        """Return maximum symbols per WebSocket connection (0 = unlimited).

        Returns:
            Maximum number of symbols allowed per connection, or 0 for unlimited.
        """
        return 0

    def _get_heartbeat_component(self) -> str:
        """Return component name for heartbeat messages.

        Override for compound identities (e.g. paper.kraken).

        Returns:
            Component name string for heartbeat topic and data message.
        """
        return f"feed.{self._get_exchange_name()}"

    def _build_data_topic(
        self, symbol: str, data_type: MarketDataType, *, timeframe: str | None = None
    ) -> str:
        """Build market data topic string.

        Override for non-standard topic formats (e.g. paper with source_exchange).

        Args:
            symbol: Native symbol identifier.
            data_type: Market data type (candles, ticks, trades).
            timeframe: Optional candle timeframe.

        Returns:
            Fully-qualified ZMQ topic string.
        """
        exchange = self._get_exchange_name()
        return market_topic(exchange, symbol, data_type, timeframe=timeframe)

    def _get_data_exchange(self) -> MarketDataExchange:
        """Return exchange name for market data envelopes.

        Override when envelope exchange differs from topic exchange
        (e.g. paper publisher reports source exchange in payloads).

        Returns:
            Exchange name for CandleData/TickData/TradeData.
        """
        return cast(MarketDataExchange, self._get_exchange_name())

    def _native_candle_timeframes(self) -> frozenset[str]:
        """Timeframes this publisher can subscribe to natively from the venue.

        Used to filter the legacy (non-synthesizing) candle consumer so a
        1m-only venue never crash-loops calling ``subscribe_candles`` with an
        unsupported timeframe, and to flag (one-time) when synthesis REPLACES a
        venue's native higher-TF feed. Default ``{"1m"}`` covers the 1m-only
        venues (futures, equities, walutomat); kraken spot overrides with its
        full native OHLC set.

        Returns:
            The set of natively-subscribable timeframe labels.
        """
        return frozenset({"1m"})

    def _candle_stream_timeframes(self) -> frozenset[str]:
        """Timeframes this publisher can consume through the candle loop.

        Returns:
            Timeframes that should start a direct candle-loop subscription.
            The base implementation is exactly the native venue set.
        """
        return self._native_candle_timeframes()

    def _candle_source_for(self, timeframe: str) -> str:
        """Provenance tag for a native-path candle from this publisher.

        ``native`` means the bar is venue-precomputed upstream OHLC (Kraken
        spot's ``ohlc:1m``, Polygon grouped-daily history). Publishers that
        COMPUTE their 1m bars from the trade/quote stream (Kraken equities and
        futures via ``TradeCandleBuilder``, Walutomat via REST quote polling)
        override this to return ``calculated`` so provenance is unambiguous.
        Higher-TF rollups carry ``synthesized`` via :meth:`_publish_synthesized_candle`
        and never flow through here.

        Args:
            timeframe: The candle timeframe label (e.g. ``"1m"``).

        Returns:
            The ``source`` tag for the row (``native`` for upstream OHLC).
        """
        return "native"

    def _candle_price_basis_for(self, timeframe: str) -> PriceBasis | None:
        """Which price this publisher's bars are marked on, for the row label.

        ``_candle_source_for`` names the MECHANISM; this names the PRICE.
        Returning ``None`` writes NULL, which is the honest label for a venue
        whose convention has never been declared - every existing publisher
        keeps that default, so this hook adds no fan-out. Walutomat overrides
        it with ``quote_mid`` because its bars are marked on the midpoint of
        the venue's two-sided top-of-book quote rather than on trade prints.

        Args:
            timeframe: The candle timeframe label (e.g. ``"1m"``).

        Returns:
            The ``price_basis`` tag for the row, or ``None`` for unlabelled.
        """
        return None

    def _subscribe_candle_stream(
        self, symbols: list[str], timeframe: str
    ) -> AsyncIterator[TradeCandleItem]:
        """Subscribe to the live candle stream for a timeframe.

        Args:
            symbols: Native symbols to subscribe for.
            timeframe: Candle timeframe interval.

        Returns:
            Async iterator of candle updates from the exchange client. A venue
            whose completion follows its consumer also yields completion marks
            and breaks.
        """
        return cast(T, self._exchange_client).subscribe_candles(symbols, timeframe)

    def _candle_live_epoch(self) -> datetime:
        """The instant the aggregator should treat as the start of live data.

        A higher-TF window opening at or after this epoch is trustworthy (every
        minute observed). Live publishers use wall-clock now; the paper publisher
        overrides this to its REPLAY START so historical replayed windows are
        trustworthy and emitted (rather than suppressed as pre-epoch).

        Returns:
            The live-consumption start time (UTC).
        """
        return datetime.now(UTC)

    def _supports_forward_fill(self) -> bool:
        """Whether forward-fill (Phase 1b) is sound for this publisher's corpus.

        Forward-fill manufactures a flat bar for an empty higher-TF window; it is
        correct ONLY for a continuous-corpus venue (24/7 crypto), never for
        session-based equities, a 24/5 FX feed, or a historical replay. Default
        ``False`` — the global ``candle_forward_fill`` setting is gated by this so
        a wall-clock flush loop can never run for a venue (or paper) where it
        would manufacture bars the strategy was never validated on. Kraken spot
        overrides to ``True``.

        Returns:
            ``True`` if forward-fill may be enabled for this publisher.
        """
        return False

    def _publishes_during_candle_seed(self) -> bool:
        """Return whether the venue starts its minute stream while loading the candle seed.

        Returns:
            Whether the venue supports buffering only the higher-timeframe inputs.
        """
        return False

    def _seals_closed_sessions(self) -> bool:
        """Whether a scheduled closure ends this venue's open higher-TF windows.

        A window closes when a later 1m arrives. On a venue with sessions the next
        one comes only after the closure, so such a venue overrides this together
        with :meth:`_flush_ended_windows` to emit its last windows during the
        closure. A venue that never closes has no use for it.

        Returns:
            ``True`` if the flush loop must run for this publisher's closures.
        """
        return False

    def _flush_ended_windows(
        self, aggregator: CandleAggregator, now: datetime
    ) -> list[tuple[str, CandleUpdate]]:
        """Collect the higher-TF bars that one flush tick may emit.

        An override has to leave a window open for at least a minute after its
        end. A restart in that minute rebuilds the window that just ended, see
        :meth:`_seed_aggregator_from_db`, and would publish it a second time.

        Args:
            aggregator: The aggregator whose windows are evaluated.
            now: Wall-clock time of the tick (UTC).

        Returns:
            Bars to publish as ``(timeframe_label, candle)`` pairs.
        """
        return aggregator.flush(now)

    def _supports_minute_completion(self) -> bool:
        """Whether a flat bar for a tradeless minute is TRUE on this venue.

        A structural venue property, not an operator preference: it holds only
        where the venue is continuously open AND this publisher's own 1m source
        is trade-driven, so a minute with no bar genuinely means "no trades"
        rather than "no session". Kraken spot (in ``trade_built`` mode) and
        Kraken futures override it. Session-based venues must NOT — a flat bar
        at 03:00 on a closed equities market is a falsehood, not a convenience —
        and neither may a polling venue that already emits per poll, nor paper /
        replay, whose bars are reconstructions rather than observations.

        Returns:
            ``True`` if flat minute bars are sound for this publisher's venue.
        """
        return False

    def _minute_completion_enabled(self) -> bool:
        """Read the live operator kill switch for minute completion.

        Consulted on every sweep (not cached), so switching the setting OFF
        stops flat bars at the next boundary with no restart and no effect on
        real bars. Switching it ON mid-process starts the flat bars, but the
        widened higher-TF flush grace is fixed at startup, so a full enable
        wants a publisher restart.

        Returns:
            ``True`` when the operator has switched minute completion on.
        """
        return self.settings.candle_minute_completion

    def _minute_completion_active(self) -> bool:
        """Whether this publisher run both may and should complete its 1m plane.

        Returns:
            ``True`` when the venue supports flat minute bars and the operator
            has switched them on.
        """
        return self._supports_minute_completion() and self._minute_completion_enabled()

    def _minute_sweep_settle_seconds(self) -> float:
        """Seconds after a minute ends before its flat bars may be swept.

        Must exceed the venue's own bar-finalization latency, otherwise the
        sweep races a real bar for the same minute and the two SCD2-supersede
        each other. The base value is the bare scheduling margin, which suits a
        venue that finalizes a minute the instant it ends; a venue with its own
        grace adds it.

        Returns:
            Settle slack in seconds.
        """
        return MINUTE_SWEEP_MARGIN_S

    def _confirmed_trade_roster(self) -> dict[str, int]:
        """Native symbols whose ``trade`` subscription is live, with their first covered minute.

        The roster must describe what the LIVE connection actually holds, not
        what the symbol mapper currently knows: a symbol the connection never
        subscribed must never receive a flat bar, however plausible its
        existence. The base publisher tracks no per-symbol subscription health
        and therefore names nobody.

        Returns:
            Live native symbols mapped to the UNIX start of the first whole
            minute their current live stretch covers; empty for publishers
            without a tracker.
        """
        return {}

    def _candle_flush_grace_seconds(self) -> float:
        """Wall-clock slack before a higher-TF window or held 1m bar is sealed.

        With minute completion active the LAST minute of every higher-TF window
        only lands at ``window_end + settle``, which is after the default 5 s
        seal — the window would be published missing its final minute and the
        arriving bar dropped as late. Widening the grace past the settle is what
        keeps the rollup whole. It also corrects the same defect for REAL
        trade-built bars, which already land past the default seal, so enabling
        minute completion changes higher-TF timing (bars publish about a settle
        later) and their content (the final minute is now included).

        Returns:
            Seconds subtracted from ``now`` by the aggregator flush and the
            native-candle finalizer flush.
        """
        if not self._minute_completion_active():
            return _CANDLE_FLUSH_GRACE_S
        return self._minute_sweep_settle_seconds() + _CANDLE_FLUSH_GRACE_S

    def _create_minute_emitter(self) -> MinuteCompletionEmitter | None:
        """Build the minute-completion emitter when this run should complete 1m.

        Returns:
            A configured emitter, or ``None`` when the venue does not support
            minute completion or the operator has it switched off.
        """
        if not self._minute_completion_active():
            return None
        return MinuteCompletionEmitter(
            roster=self._confirmed_trade_roster,
            enabled=self._minute_completion_enabled,
            settle_seconds=self._minute_sweep_settle_seconds(),
        )

    def _mark_feed_message(self) -> None:
        """Record an inbound venue frame for liveness and minute witnessing.

        The monotonic watermark answers "how long since the last frame, now",
        which is what the dark-feed watchdog needs. The emitter's witness
        answers "was the socket delivering during minute M", which the watchdog
        cannot: a scalar keeps no history. Both are fed from the same call so
        they can never disagree about what arrived.

        Returns:
            None.
        """
        self._last_message_at = monotonic()
        emitter = self._minute_emitter
        if emitter is not None:
            emitter.observe_feed_frame()

    def _mark_minute_feed_break(self) -> None:
        """Bar every minute overlapping a detected reconnect or recovery.

        Returns:
            None.
        """
        self._reset_quote_funding_capture()
        emitter = self._minute_emitter
        if emitter is not None:
            emitter.mark_feed_break()

    def _note_real_1m_bar(self, candle: CandleUpdate, timeframe: str) -> None:
        """Record a real 1m frame as this symbol's newest observed minute.

        Args:
            candle: The real candle frame just taken off the stream.
            timeframe: Timeframe of the stream that produced it.

        Returns:
            None.
        """
        emitter = self._minute_emitter
        if emitter is None or timeframe != "1m":
            return
        emitter.observe_feed_frame()
        emitter.observe_real_bar(candle)

    async def _sweep_completed_minute(self, exchange: MarketDataExchange, timeframe: str) -> None:
        """Publish and persist the flat bars owed for the minute that just settled.

        Runs inside the candle loop's own task, so each flat bar is folded into
        the higher-TF aggregator before the time-driven flush task can seal the
        enclosing window — the same ordering guarantee the real fold path relies
        on. Flat bars take the synthesized route (:meth:`_publish_synthesized_candle`)
        rather than :meth:`_process_candle` deliberately: that route neither
        refreshes ``_last_message_at`` nor stamps ``_last_data_timestamps``, so
        a self-emitted bar can never forge feed liveness for the dark-feed
        watchdog or hide a dark symbol from the heartbeat's lag figure.

        It first supervises the venue's candle producer, then synchronizes the
        completion mode; while completion follows the consumer the marks drive
        the sweep instead, so the wall clock sweeps nothing.

        Args:
            exchange: Data exchange stamped on outbound/persisted rows.
            timeframe: Native timeframe of the stream being consumed.

        Returns:
            None.
        """
        self._supervise_candle_producer()
        if self._sync_completion_mode():
            return
        emitter = self._minute_emitter
        if emitter is None or timeframe != "1m":
            return
        for index, flat in enumerate(emitter.due_flat_bars(wall_clock())):
            await self._publish_one_flat_bar(flat, exchange, emitter)
            if index % _SWEEP_YIELD_EVERY == _SWEEP_YIELD_EVERY - 1:
                await asyncio.sleep(0)

    def _completion_follows_consumer(self) -> bool:
        """Whether minute completion and the flush follow the consumer's marks.

        Read on every call. The base publisher has no completion marks, so its
        completion always follows the wall clock.

        Returns:
            ``False``; a venue with an in-band completion stream overrides it.
        """
        return False

    def _supervise_candle_producer(self) -> None:
        """Restart a venue-side candle producer that stopped on its own.

        A no-op in the base, which has no such producer.
        """

    def _has_candle_producer_supervision(self) -> bool:
        """Return whether the subclass enables 1m trade-built producer supervision."""
        return False

    def _needs_candle_sweep(self, timeframe: str) -> bool:
        """Return whether ``_candle_loop`` for ``timeframe`` requires a 1 Hz sweep."""
        return timeframe == "1m" and (
            self._minute_emitter is not None or self._has_candle_producer_supervision()
        )

    def _current_trade_candle_generation(self) -> int | None:
        """Return the generation of the venue's trade-built candle stream.

        Returns:
            ``None`` in the base, which has no such stream, so no mark is ever
            current.
        """
        return None

    def _discard_trade_candle_backlog(self) -> TradeCandleBreak | None:
        """Discard the venue's queued candle backlog for a lagging consumer.

        Returns:
            ``None`` in the base, which has no such queue.
        """
        return None

    def _max_consumer_lag_seconds(self) -> int:
        """Return the bound on the candle consumer's lag, or ``0`` to disable it.

        Returns:
            ``0`` in the base.
        """
        return 0

    def _request_candle_catchup(self) -> None:
        """Ask the venue's native-history catchup to reconcile lost minutes.

        A no-op in the base, which has no catchup.
        """

    def _trade_candle_health(self) -> JsonObject:
        """Return the venue's trade-built candle stream health for the heartbeat.

        Returns:
            An empty object in the base, which has no such stream.
        """
        return {}

    def _sync_completion_mode(self) -> bool:
        """Bring the completion state and the aggregator's authoring in line with the mode.

        Reads :meth:`_completion_follows_consumer` once. A switch to the wall
        clock takes effect at once; a switch from it waits for the next mark of
        the current generation. Called before every emission entry point, so no
        emission is authored in a mode other than its own.

        Returns:
            Whether completion follows the consumer.
        """
        follows = self._completion_follows_consumer()
        if not follows:
            self._completion_clock = CompletionClock.WALL
            self._completion_through = None
        elif self._completion_clock is CompletionClock.WALL:
            self._completion_clock = CompletionClock.WAITING
        aggregator = self._candle_aggregator
        if aggregator is not None:
            aggregator.authoring = follows
        return follows

    def _wall_clock_flush_due(self) -> bool:
        """Return whether a periodic flush tick may seal and fill on the wall clock.

        Only the candle loop moves the completion state, so a wall-clock minute
        sweep that is publishing its flat bars always finishes in the mode it
        started in: a tick never switches the state into following the consumer
        while that sweep is suspended. The tick therefore only reads. It flushes
        while the state is the wall clock and the setting still says so, and
        skips otherwise until the candle loop has synchronized.

        Returns:
            True while completion follows the wall clock.
        """
        if self._completion_clock is not CompletionClock.WALL:
            return False
        return not self._completion_follows_consumer()

    def _mark_is_current(self, mark: TradeCandleMark) -> bool:
        """Return whether a mark may still move the completion state.

        Re-reads the mode, so a switch to the wall clock or a break while an
        earlier minute of the mark was being published stops the mark.

        Args:
            mark: The completion mark being handled.

        Returns:
            True while completion follows the consumer and the mark belongs to
            the stream's current generation, which every break advances.
        """
        if not self._sync_completion_mode():
            return False
        return mark.generation == self._current_trade_candle_generation()

    async def _advance_completion(
        self, mark: TradeCandleMark, exchange: MarketDataExchange
    ) -> None:
        """Sweep, seal and fill everything a completion mark certifies, then record it.

        The mark is handled completely before the loop asks for the next item,
        so every minute it certifies is swept, and every window ending at it is
        sealed, before any later bar of its generation is observed. A mark of
        another generation is ignored and counted. The state moves only if the
        mark is still current after its sweep and its flush.

        Args:
            mark: The completion mark taken off the stream.
            exchange: Data exchange stamped on outbound/persisted rows.
        """
        if not self._sync_completion_mode():
            return
        if not self._mark_is_current(mark):
            self._stale_trade_candle_marks += 1
            return
        aggregator = self._candle_aggregator
        if aggregator is not None:
            aggregator.certify(mark.through, mark.produced_at)
        if not await self._sweep_marked_minutes(mark, exchange):
            return
        if aggregator is not None:
            flushed = aggregator.flush_through(mark.through, mark.produced_at)
            self._drain_aggregator_repair_signals()
            for tf_label, synth in flushed:
                await self._publish_synthesized_candle(synth, exchange, tf_label)
        if self._mark_is_current(mark):
            self._completion_clock = CompletionClock.PROGRESS
            self._completion_through = mark.through

    async def _sweep_marked_minutes(
        self, mark: TradeCandleMark, exchange: MarketDataExchange
    ) -> bool:
        """Publish the flat bars of every minute a mark certifies, one minute at a time.

        Args:
            mark: The completion mark being handled.
            exchange: Data exchange stamped on outbound/persisted rows.

        Returns:
            True when every minute was considered with the mark still current;
            False when the mark stopped being current, leaving the remaining
            minutes to the cursor.
        """
        emitter = self._minute_emitter
        through = mark.through.timestamp()
        while self._mark_is_current(mark):
            step = (
                None
                if emitter is None
                else emitter.next_flat_minute(through, acquired_at=mark.produced_at)
            )
            if emitter is None or step is None:
                return True
            for index, flat in enumerate(step[1]):
                await self._publish_one_flat_bar(flat, exchange, emitter)
                if index % _SWEEP_YIELD_EVERY == _SWEEP_YIELD_EVERY - 1:
                    await asyncio.sleep(0)
        return False

    def _handle_trade_candle_break(self, brk: TradeCandleBreak) -> None:
        """Run the break path of the stream without a venue-side reset.

        Only the aggregator is suspended: no window spanning the lost minutes is
        published as complete. A kept builder still holds the current minute; a
        rebuilt one lost it, so live minutes are whole again only after it. The emitter bars
        the settle window and arms its floor, the state waits for the new
        generation's first mark, and the catchup is asked to reconcile.

        Args:
            brk: The break, from the stream or from a lag discard.
        """
        self._suspend_aggregator_across_break(
            datetime.now(UTC) if brk.builder_kept else self._feed_break_resume_at()
        )
        self._note_trade_candle_break(brk)
        self._request_candle_catchup()
        logger.warning(
            f"{self._get_exchange_name()}: trade-built candle stream break "
            f"reason={brk.reason.value} generation={brk.generation} lost_bars={brk.lost_bars} "
            f"lost_from={brk.lost_from} lost_through={brk.lost_through} "
            f"arm_after={brk.arm_after}"
        )

    def _note_trade_candle_break(self, brk: TradeCandleBreak) -> None:
        """Record a break of the trade-built stream in the completion state and the emitter.

        Unless completion follows the wall clock, it waits for the new
        generation. In both modes the emitter forgets every carried close and
        arms its floor, because a carried close is stale after any break.

        Args:
            brk: The break of the stream.
        """
        if self._completion_clock is not CompletionClock.WALL:
            self._completion_clock = CompletionClock.WAITING
            self._completion_through = None
        emitter = self._minute_emitter
        if emitter is None:
            return
        arm_after = None if brk.arm_after is None else int(brk.arm_after.timestamp())
        emitter.mark_trade_break(arm_after=arm_after)

    def _check_consumer_lag(self, item_at: datetime | None) -> None:
        """Record the consumer's lag at an item, and discard a backlog beyond the bound.

        The lag is the wall clock at consumption minus the item's acquisition or
        production. Beyond a positive bound the queued backlog is discarded and
        the discard path runs; the item in hand is then handled as usual. A
        negative lag, from a backward clock step, reads as zero.

        Args:
            item_at: The item's acquisition or production time, or ``None`` for
                an item that carries neither.
        """
        if item_at is None:
            return
        lag = max(0.0, wall_clock() - item_at.timestamp())
        self._consumer_lag_s = lag
        worst = self._consumer_lag_max_s
        self._consumer_lag_max_s = lag if worst is None else max(worst, lag)
        bound = self._max_consumer_lag_seconds()
        if bound <= 0 or lag <= bound:
            return
        brk = self._discard_trade_candle_backlog()
        if brk is not None:
            self._handle_trade_candle_break(brk)

    def _take_consumer_lag(self) -> JsonObject:
        """Return the consumer-lag figures and restart the maximum.

        Called once per heartbeat, so the maximum covers the interval since the
        previous heartbeat.

        Returns:
            The lag at the newest consumed item and the maximum since the last
            call, in seconds, or ``None`` before any item.
        """
        worst = self._consumer_lag_max_s
        self._consumer_lag_max_s = None
        return {"consumer_lag_s": self._consumer_lag_s, "consumer_lag_max_s": worst}

    async def _publish_one_flat_bar(
        self,
        flat: CandleUpdate,
        exchange: MarketDataExchange,
        emitter: MinuteCompletionEmitter,
    ) -> None:
        """Fold and publish one flat bar, absorbing any failure it raises.

        The guard is not defensive padding. ``_candle_loop``'s handler is
        TERMINAL — it logs and lets the ``while`` loop exit — so a single
        raise anywhere in a wall-clock sweep of roughly 1500 symbols would
        close the stream for the whole venue. Trading a lost bar for a dead
        feed is never the right exchange, so each bar is isolated and the
        remaining symbols still publish.

        The loss is genuinely permanent and is recorded as such: the symbol's
        floor advanced when the bar was BUILT, so the next sweep refuses this
        minute as already emitted. ``mark_publish_failed`` is the only trace
        it leaves.

        Args:
            flat: The flat bar to fold and publish.
            exchange: Data exchange stamped on outbound/persisted rows.
            emitter: Emitter to notify when the publish fails.

        Returns:
            None.
        """
        aggregator = self._candle_aggregator
        try:
            synthesized: list[tuple[str, CandleUpdate]] = (
                [] if aggregator is None else aggregator.fold(flat)
            )
            self._drain_aggregator_repair_signals()
            await self._publish_synthesized_candle(flat, exchange, "1m")
            for tf_label, synth in synthesized:
                await self._publish_synthesized_candle(synth, exchange, tf_label)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            emitter.mark_publish_failed()
            logger.error(
                f"{self._get_exchange_name()}: flat bar publish failed for {flat.symbol}: {exc}"
            )

    async def _ensure_instrument(self, native_symbol: str) -> str | None:
        """Resolve instrument_public_id for a native symbol, using cache.

        Args:
            native_symbol: Native exchange symbol (e.g. 'BTC-USD').

        Returns:
            The instrument_public_id string, or None if the symbol cannot be
            split or has no active Symbol row.
        """
        cached = self._instrument_cache.get(native_symbol)
        if cached is not None:
            return cached
        repository = self._require_repository()
        now = datetime.now(UTC)
        symbol_pid = await resolve_symbol_public_id(repository, native_symbol, as_of=now)
        if symbol_pid is None:
            logger.warning(f"MarketDataPublisherService: No active Symbol row for {native_symbol}")
            return None
        _id, instrument_public_id = await repository.ensure_instrument(
            symbol_public_id=symbol_pid,
            exchange=self._get_exchange_name(),
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence("instruments"),
            timestamp=now,
            source_exchange=self._get_instrument_source_exchange(),
        )
        self._instrument_cache[native_symbol] = instrument_public_id
        self._instrument_id_to_symbol[instrument_public_id] = native_symbol
        return instrument_public_id

    def _get_instrument_source_exchange(self) -> str | None:
        """Return the source-venue identity to stamp on ensured instruments.

        The paper publisher overrides this with its bound source
        exchange so the paper instrument row records which real venue
        it replays/prices from (the canonical source→paper identity
        mapping, PnL Phase 1). Real-venue publishers return ``None`` —
        their instruments ARE the source.

        Returns:
            The lowercase source exchange name, or ``None``.
        """
        return None

    def _get_frame_provenance(self) -> tuple[FrameOrigin, datetime | None, datetime | None]:
        """Return the provenance stamped on every published market frame.

        The REPLAYING paper publisher overrides this with
        ``("replay", window_start, window_end)`` — it is the only
        component that knows its window, and per-frame immutable
        provenance is what lets a detached consult task inherit the
        triggering frame's origin (PnL Phase 1, incident #3). Live
        publishers stamp ``("live", None, None)``.

        Returns:
            Tuple of (origin, replay window start, replay window end).
        """
        return ("live", None, None)

    def _resolve_candle_public_id(
        self, instrument_public_id: str, timeframe: str, open_at: datetime
    ) -> str:
        """Resolve the public_id for a candle from the in-memory cache.

        If the cache holds a matching (instrument_public_id, timeframe) entry
        whose open_at equals the incoming value, the existing public_id is
        reused. Otherwise the key's deterministic id
        (:func:`~snapper.core.candle_identity.deterministic_candle_public_id`)
        is used and the cache is updated, so every writer that creates the
        key stores the same id.

        Args:
            instrument_public_id: Instrument public identity string.
            timeframe: Candle timeframe (e.g. '1m').
            open_at: Candle interval start time.

        Returns:
            The public_id string to use for this candle on ZMQ and in the DB.
        """
        cache_key = (instrument_public_id, timeframe)
        cached = self._candle_id_cache.get(cache_key)
        if cached is not None and cached[0] == open_at:
            return cached[1]
        public_id = deterministic_candle_public_id(instrument_public_id, timeframe, open_at)
        self._candle_id_cache[cache_key] = (open_at, public_id)
        return public_id

    async def _resolve_live_candle_public_id(
        self, instrument_public_id: str, timeframe: str, open_at: datetime, native_symbol: str
    ) -> str:
        """Resolve an event identity through the publisher's synchronization boundary.

        Args:
            instrument_public_id: Canonical instrument identity.
            timeframe: Explicit candle timeframe.
            open_at: Candle business opening boundary.
            native_symbol: Native symbol whose persistence policy owns the row.

        Returns:
            Logical identity shared by publication and its durable write.
        """
        return self._resolve_candle_public_id(instrument_public_id, timeframe, open_at)

    def _batch_age_remaining(
        self, batch_start: float | None, ev_loop: asyncio.AbstractEventLoop
    ) -> float:
        """Return seconds until the current batch should be flushed by age.

        Args:
            batch_start: Monotonic timestamp when the first row entered the
                batch, or None if the batch is empty.
            ev_loop: Running event loop (for monotonic clock).
        """
        if batch_start is None:
            return self._batch_max_age_s
        return max(0.0, self._batch_max_age_s - (ev_loop.time() - batch_start))

    @staticmethod
    def _track_batch_start(batch_start: float | None, ev_loop: asyncio.AbstractEventLoop) -> float:
        """Return existing batch_start or current loop time for a new batch.

        Args:
            batch_start: Current batch start timestamp, or None if empty.
            ev_loop: Running event loop (for monotonic clock).
        """
        if batch_start is None:
            return ev_loop.time()
        return batch_start

    def _writer_loop_has_work[WriterRow: _WriterRow](
        self,
        queue: asyncio.Queue[WriterRow],
        state: _WriterBatchState[WriterRow],
    ) -> bool:
        """Return whether a writer loop still has rows to drain.

        Args:
            queue: Writer queue owned by the concrete data type.
            state: Mutable batch state for the current writer.

        Returns:
            True while the publisher is running, queued rows remain, or
            the current batch still needs flushing.
        """
        return (
            self.running
            or (queue is self._candle_write_queue and self._candle_shutdown_repair_drain_active)
            or not queue.empty()
            or bool(state.batch)
        )

    def _writer_shutdown_flush_needed[WriterRow: _WriterRow](
        self,
        queue: asyncio.Queue[WriterRow],
        state: _WriterBatchState[WriterRow],
    ) -> bool:
        """Return whether shutdown should flush the final held batch.

        Args:
            queue: Writer queue owned by the concrete data type.
            state: Mutable batch state for the current writer.

        Returns:
            True when the publisher is stopped, the queue is empty, and
            only the in-flight batch remains.
        """
        return not self.running and queue.empty() and bool(state.batch)

    def _writer_batch_age_elapsed[WriterRow: _WriterRow](
        self,
        state: _WriterBatchState[WriterRow],
        ev_loop: asyncio.AbstractEventLoop,
    ) -> bool:
        """Return whether the current writer batch should flush by age.

        Args:
            state: Mutable batch state for the current writer.
            ev_loop: Running event loop (for monotonic clock).

        Returns:
            True when there is no active timer or the timer has expired.
        """
        return (
            state.started_at is None or self._batch_age_remaining(state.started_at, ev_loop) <= 0.0
        )

    @staticmethod
    async def _flush_writer_state[WriterRow: _WriterRow](
        state: _WriterBatchState[WriterRow],
        flush_batch: _WriterFlush[WriterRow],
    ) -> None:
        """Flush a writer state batch and clear its timer after success.

        Args:
            state: Mutable batch state for the current writer.
            flush_batch: Concrete batch flush coroutine.
        """
        await flush_batch(state.batch)
        state.started_at = None

    async def _read_writer_row_or_flush_timeout[WriterRow: _WriterRow](
        self,
        queue: asyncio.Queue[WriterRow],
        state: _WriterBatchState[WriterRow],
        ev_loop: asyncio.AbstractEventLoop,
        poll_s: float,
        batch_age_budget_s: float,
        flush_batch: _WriterFlush[WriterRow],
    ) -> WriterRow | None:
        """Read one writer row or flush an aged batch after polling timeout.

        Args:
            queue: Writer queue owned by the concrete data type.
            state: Mutable batch state for the current writer.
            ev_loop: Running event loop (for monotonic clock).
            poll_s: Maximum wait per queue poll during shutdown.
            batch_age_budget_s: Remaining age budget for the current batch.
            flush_batch: Concrete batch flush coroutine.

        Returns:
            The next row when one was available, otherwise None.
        """
        try:
            async with asyncio.timeout(min(batch_age_budget_s, poll_s)):
                return await queue.get()
        except TimeoutError:
            if self._writer_batch_age_elapsed(state, ev_loop):
                await self._flush_writer_state(state, flush_batch)
            return None

    async def _append_writer_row_and_flush_if_full[WriterRow: _WriterRow](
        self,
        row: WriterRow,
        state: _WriterBatchState[WriterRow],
        ev_loop: asyncio.AbstractEventLoop,
        max_rows: int,
        flush_batch: _WriterFlush[WriterRow],
    ) -> None:
        """Append a writer row and flush the batch when it reaches capacity.

        Args:
            row: Row returned from the writer queue.
            state: Mutable batch state for the current writer.
            ev_loop: Running event loop (for monotonic clock).
            max_rows: Concrete writer batch size limit.
            flush_batch: Concrete batch flush coroutine.
        """
        state.batch.append(row)
        state.started_at = self._track_batch_start(state.started_at, ev_loop)
        if len(state.batch) >= max_rows:
            await self._flush_writer_state(state, flush_batch)

    async def _drain_writer_session[WriterRow: _WriterRow](
        self,
        queue: asyncio.Queue[WriterRow],
        state: _WriterBatchState[WriterRow],
        max_rows: int,
        poll_s: float,
        flush_batch: _WriterFlush[WriterRow],
    ) -> None:
        """Drain one writer session until shutdown or session loss.

        Args:
            queue: Writer queue owned by the concrete data type.
            state: Mutable batch state for the current writer.
            max_rows: Concrete writer batch size limit.
            poll_s: Maximum wait per queue poll during shutdown.
            flush_batch: Concrete batch flush coroutine.
        """
        ev_loop = asyncio.get_event_loop()
        while self._writer_loop_has_work(queue, state):
            if self._writer_shutdown_flush_needed(queue, state):
                await self._flush_writer_state(state, flush_batch)
                continue
            batch_age_budget_s = self._batch_age_remaining(state.started_at, ev_loop)
            if batch_age_budget_s <= 0.0:
                await self._flush_writer_state(state, flush_batch)
                continue
            row = await self._read_writer_row_or_flush_timeout(
                queue, state, ev_loop, poll_s, batch_age_budget_s, flush_batch
            )
            if row is None:
                continue
            await self._append_writer_row_and_flush_if_full(
                row, state, ev_loop, max_rows, flush_batch
            )

    def _writer_recovery_finished[WriterRow: _WriterRow](
        self,
        queue: asyncio.Queue[WriterRow],
        state: _WriterBatchState[WriterRow],
    ) -> bool:
        """Return whether writer recovery can stop after session loss.

        Args:
            queue: Writer queue owned by the concrete data type.
            state: Mutable batch state for the current writer.

        Returns:
            True when shutdown is complete and no rows remain.
        """
        return not self.running and queue.empty() and not state.batch

    @staticmethod
    async def _writer_recovery_backoff(
        label: str,
        backoff_s: float,
        held_rows: int,
        exc: _WriterSessionLostError,
    ) -> float:
        """Log writer session loss and sleep before reopening.

        Args:
            label: Data type label for log output.
            backoff_s: Current exponential backoff delay.
            held_rows: Rows still held in the writer batch.
            exc: Session loss exception that triggered recovery.

        Returns:
            The next capped exponential backoff delay.
        """
        logger.warning(
            f"{label} writer: session lost ({exc}); reopening in {backoff_s:.1f}s "
            f"with {held_rows} rows held"
        )
        await asyncio.sleep(backoff_s)
        return min(backoff_s * 2.0, _WRITER_RECONNECT_MAX_BACKOFF_S)

    async def _candle_loop(self, symbols: list[str], timeframe: str) -> None:
        """Subscribe to candle data, publish to ZMQ, and hand off DB rows to the writer.

        Ingest-only mirror of :meth:`_tick_loop`:
        drains the exchange WS iterator, publishes to ZMQ via
        :meth:`_process_candle`, and enqueues the resulting row on
        :attr:`_candle_write_queue` for the dedicated writer task.
        Never awaits ``_flush_candle_batch`` — that responsibility
        lives entirely in :meth:`_candle_writer_loop` so SQLite
        commit latency cannot block the WS-queue consumer.

        Uses the candle ID cache to ensure the same public_id is
        used on ZMQ and in the database for a given (instrument,
        timeframe, open_at) window.

        Each 1m frame is folded into the higher-timeframe aggregator
        SYNCHRONOUSLY, before the first ``await`` after receiving it, so the
        time-driven :meth:`_candle_flush_loop` (a separate task) cannot interleave
        at an intermediate await and finalize/seal a window before this frame is
        folded — which would otherwise drop the in-hand frame as late. The
        synthesized bars are published after the native 1m to preserve outbound
        ordering.

        Args:
            symbols: List of symbols to subscribe to for candle data.
            timeframe: Candle timeframe interval (e.g., '1m', '5m', '1h').
        """
        if not self._exchange_client:
            logger.error(_EXCHANGE_NOT_INIT_MSG)
            return
        if not self.running:
            return
        exchange = self._get_data_exchange()
        exchange_label = self._get_exchange_name()
        iterator = self._subscribe_candle_stream(symbols, timeframe)
        try:
            if not self._needs_candle_sweep(timeframe):
                await self._drain_candle_stream(
                    iterator, exchange, exchange_label, timeframe, sweep_lock=None
                )
            else:
                await self._run_candle_stream_with_sweep(
                    iterator, exchange, exchange_label, timeframe
                )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Candle loop error for {symbols}: {e}")

    async def _drain_candle_stream(
        self,
        iterator: AsyncIterator[CandleUpdate | TradeCandleMark | TradeCandleBreak],
        exchange: MarketDataExchange,
        exchange_label: str,
        timeframe: str,
        *,
        sweep_lock: asyncio.Lock | None,
    ) -> None:
        """Consume candle stream items directly without per-message future/wait allocations."""
        async for candle in iterator:
            if not self.running:
                break
            if sweep_lock is None:
                await self._consume_candle_stream_item(candle, exchange, exchange_label, timeframe)
            else:
                async with sweep_lock:
                    await self._consume_candle_stream_item(
                        candle, exchange, exchange_label, timeframe
                    )

    async def _periodic_candle_sweep(
        self,
        exchange: MarketDataExchange,
        timeframe: str,
        sweep_lock: asyncio.Lock,
        stop_requested: Callable[[], bool],
    ) -> None:
        """Run completed-minute emitter and producer supervision checks at 1 Hz."""
        await asyncio.sleep(0)
        while self.running:
            async with sweep_lock:
                await self._sweep_completed_minute(exchange, timeframe)
            if not self.running or stop_requested():
                break
            await asyncio.sleep(_CANDLE_SWEEP_INTERVAL_S)

    async def _run_candle_stream_with_sweep(
        self,
        iterator: AsyncIterator[CandleUpdate | TradeCandleMark | TradeCandleBreak],
        exchange: MarketDataExchange,
        exchange_label: str,
        timeframe: str,
    ) -> None:
        """Run ``_drain_candle_stream`` concurrently with 1 Hz sweep serialization."""
        sweep_lock = asyncio.Lock()
        stop_sweep = False
        consume_task = asyncio.create_task(
            self._drain_candle_stream(
                iterator, exchange, exchange_label, timeframe, sweep_lock=sweep_lock
            )
        )
        sweep_task = asyncio.create_task(
            self._periodic_candle_sweep(exchange, timeframe, sweep_lock, lambda: stop_sweep)
        )
        try:
            done, pending = await asyncio.wait(
                {consume_task, sweep_task}, return_when=asyncio.FIRST_COMPLETED
            )
            stop_sweep = True
            should_finish_active_sweep = (
                consume_task in done
                and sweep_task in pending
                and self.running
                and not consume_task.cancelled()
                and consume_task.exception() is None
                and sweep_lock.locked()
            )
            if should_finish_active_sweep:
                await sweep_task
            else:
                await self._stop_sibling_candle_tasks(pending)
            outcomes = await asyncio.gather(consume_task, sweep_task, return_exceptions=True)
            for task, outcome in zip((consume_task, sweep_task), outcomes, strict=True):
                if task in done and isinstance(outcome, BaseException):
                    raise outcome
            if consume_task in done and self.running:
                await self._sweep_completed_minute(exchange, timeframe)
        finally:
            await self._stop_sibling_candle_tasks((consume_task, sweep_task))

    @staticmethod
    async def _stop_sibling_candle_tasks(
        tasks: Iterable[asyncio.Task[None]],
    ) -> None:
        """Cancel pending siblings and join outcomes while preserving caller cancellation."""
        task_list = list(tasks)
        for task in task_list:
            if not task.done():
                task.cancel()
        await asyncio.gather(*task_list, return_exceptions=True)

    async def _consume_candle_stream_item(
        self,
        candle: CandleUpdate | object,
        exchange: MarketDataExchange,
        exchange_label: str,
        timeframe: str,
    ) -> bool:
        """Handle one stream item, so that a single failure does not end the loop.

        The catch-up is asked to refill what the item did not publish, and a
        failed candle counts as a lost row. After a failed completion mark the
        state has not moved, so the next mark certifies its minutes too. A
        failed break is never skipped, because windows with lost minutes could
        then be published as complete.

        Args:
            candle: Stream item returned by the candle iterator.
            exchange: Data exchange stamped on outbound/persisted rows.
            exchange_label: Exchange label used for write-queue drop logging.
            timeframe: Native timeframe of the stream being consumed.

        Returns:
            ``False`` when the iterator sentinel was observed, otherwise ``True``.

        Raises:
            Exception: The failure of a break, or the last one of
                ``_CANDLE_ITEM_FAILURE_LIMIT`` failures in a row.
        """
        try:
            should_continue = await self._handle_candle_stream_item(
                candle, exchange, exchange_label, timeframe
            )
        except Exception as exc:
            if not isinstance(candle, TradeCandleMark | TradeCandleBreak):
                self._candle_rows_lost += 1
            self._request_candle_catchup()
            self._candle_item_failures += 1
            if (
                isinstance(candle, TradeCandleBreak)
                or self._candle_item_failures >= _CANDLE_ITEM_FAILURE_LIMIT
            ):
                self._candle_item_failures = 0
                raise
            logger.error(
                f"{exchange_label}: {type(candle).__name__} failed "
                f"({self._candle_item_failures} in a row); the candle loop goes on: {exc!r}"
            )
            return True
        self._candle_item_failures = 0
        return should_continue

    async def _handle_candle_stream_item(
        self,
        candle: CandleUpdate | object,
        exchange: MarketDataExchange,
        exchange_label: str,
        timeframe: str,
    ) -> bool:
        """Given one stream item, when consumed, then publish and enqueue its effects.

        Args:
            candle: Stream item returned by the candle iterator.
            exchange: Data exchange stamped on outbound/persisted rows.
            exchange_label: Exchange label used for write-queue drop logging.
            timeframe: Native timeframe of the stream being consumed.

        Returns:
            ``False`` when the iterator sentinel was observed, otherwise ``True``.

        Raises:
            Exception: Propagates publish, process, or synthesis failures unchanged.
        """
        if isinstance(candle, TradeCandleMark):
            self._check_consumer_lag(candle.produced_at)
            await self._advance_completion(candle, exchange)
            return True
        if isinstance(candle, TradeCandleBreak):
            self._handle_trade_candle_break(candle)
            return True
        candle_update = cast(CandleUpdate, candle)
        self._check_consumer_lag(candle_update.acquired_at)
        self._sync_completion_mode()
        self._note_real_1m_bar(candle_update, timeframe)
        synthesized: list[tuple[str, CandleUpdate]] = []
        aggregator = self._candle_aggregator
        if aggregator is not None and timeframe == "1m":
            synthesized = aggregator.fold(candle_update)
            self._drain_aggregator_repair_signals()
        row = await self._process_candle(candle_update, exchange, timeframe)
        if row is not None:
            released = self._observe_native_candle(candle_update.symbol, row)
            self._enqueue_finalized_candles(released, exchange, exchange_label)
        for tf_label, synth in synthesized:
            await self._publish_synthesized_candle(synth, exchange, tf_label)
        return True

    def _observe_native_candle(
        self, native_symbol: str, row: CandleUpsertRow
    ) -> list[tuple[str, CandleUpsertRow]]:
        """Route a native candle row through the finalizer (or pass it through).

        Args:
            native_symbol: Native symbol of the frame (for the persist gate).
            row: The built candle row for the current frame.

        Returns:
            ``(native_symbol, row)`` pairs to persist — the finalizer's release
            set, or the row as-is when no finalizer is installed (non-candle
            publishers / direct-call tests).
        """
        if self._native_finalizer is None:
            return [(native_symbol, row)]
        return self._native_finalizer.observe(native_symbol, row)

    def _enqueue_finalized_candles(
        self,
        released: list[tuple[str, CandleUpsertRow]],
        exchange: MarketDataExchange,
        exchange_label: str,
    ) -> list[_EnqueuedCandleWrite]:
        """Enqueue each released candle row that passes the per-symbol persist gate.

        Args:
            released: ``(native_symbol, row)`` pairs released by the finalizer.
            exchange: Exchange for the persist-policy lookup.
            exchange_label: Exchange label for write-queue drop logging.

        Returns:
            Enqueued rows paired with their write sequence.
        """
        enqueued: list[_EnqueuedCandleWrite] = []
        for native_symbol, row in released:
            if self._should_persist_row("candles", exchange, native_symbol):
                sequence = self._assign_candle_write_sequence(row)
                evicted = _enqueue_or_drop_oldest_candle_write(
                    self._candle_write_queue, row, exchange_label
                )
                if evicted is not None:
                    self._evict_candle_write(evicted)
                enqueued.append(_EnqueuedCandleWrite(native_symbol, row, sequence))
        self._bind_enqueued_corrections_to_late_drops(enqueued)
        return enqueued

    def _assign_candle_write_sequence(self, row: CandleUpsertRow) -> int:
        """Assign and remember the monotonic write sequence for a queued row.

        Args:
            row: Candle row placed on the writer queue.

        Returns:
            Monotonic publisher-local write sequence.
        """
        self._next_candle_write_sequence += 1
        sequence = self._next_candle_write_sequence
        self._candle_write_sequence_by_row_id[id(row)] = _TrackedCandleWrite(row, sequence)
        return sequence

    def _forget_candle_write_sequence(self, row: CandleUpsertRow) -> int | None:
        """Drop tracking for a row that will not be committed by the writer.

        Args:
            row: Candle row leaving the queue without a successful commit.

        Returns:
            The forgotten sequence if the row was tracked.
        """
        sequence = self._pop_candle_write_sequence(row)
        if sequence is not None:
            self._forget_deferred_seed_minute_write(sequence)
            self._resolve_candle_repair_output(sequence, committed=False)
            self._drop_uncommitted_candle_write_dependents(sequence)
        return sequence

    def _pop_candle_write_sequence(self, row: CandleUpsertRow) -> int | None:
        """Drop row-to-sequence tracking without changing repair state.

        Args:
            row: Candle row whose tracking should be removed.

        Returns:
            The forgotten sequence if the row was tracked.
        """
        row_id = id(row)
        tracked = self._candle_write_sequence_by_row_id.get(row_id)
        if tracked is None or tracked.row is not row:
            return None
        del self._candle_write_sequence_by_row_id[row_id]
        return tracked.sequence

    def _mark_candle_writes_committed(self, rows: list[CandleUpsertRow]) -> None:
        """Mark queued candle rows as durably committed by exact sequence.

        Each successful commit resets candle recovery, including partial
        progress during row-by-row fallback and writes without sequence tracking.

        Args:
            rows: Candle rows successfully committed by the writer.
        """
        self._candle_writer_backoff_s = _WRITER_RECONNECT_INITIAL_BACKOFF_S
        committed = False
        unblocked_keys: list[_CandleRepairKey] = []
        for row in rows:
            sequence = self._pop_candle_write_sequence(row)
            if sequence is None:
                continue
            waiting = self._candle_repair_keys_by_sequence.get(sequence)
            if waiting:
                unblocked_keys.extend(waiting)
            self._committed_candle_write_sequences.add(sequence)
            self._resolve_candle_repair_output(sequence, committed=True)
            self._cleanup_committed_candle_write_sequence(sequence)
            committed = True
        for key in unblocked_keys:
            pending = self._pending_candle_repairs.get(key)
            if pending is not None and pending.output_sequence is None:
                self._track_repair_plan_update(key, pending)
        self._note_committed_1m_rows(rows)
        if committed:
            self._candle_repair_event.set()

    def _resolve_committed_candle_symbol(self, instrument_public_id: str) -> str | None:
        """Resolve native symbol from an instrument UUID if tracked locally.

        Args:
            instrument_public_id: Canonical instrument identifier stamped on a committed row.

        Returns:
            Matching native symbol, or ``None`` when the publisher has not mapped it.
        """
        symbol = self._instrument_id_to_symbol.get(instrument_public_id)
        if symbol is not None:
            return symbol
        if (
            instrument_public_id in self._pending_candle_repairs_by_symbol
            or instrument_public_id in self._catchup_clean_windows
        ):
            return instrument_public_id
        return None

    def _note_committed_1m_rows(self, rows: Sequence[CandleUpsertRow]) -> None:
        """Notify source-waiters and catchup cache for any committed complete 1m rows.

        Args:
            rows: Committed candle rows from live writes or catchup persistence.
        """
        minutes_by_symbol: dict[str, set[datetime]] = {}
        for row in rows:
            if row.get("timeframe") != "1m" or not row.get("complete"):
                continue
            symbol = self._resolve_committed_candle_symbol(row["instrument_public_id"])
            if symbol is not None:
                minutes_by_symbol.setdefault(symbol, set()).add(row["open_at"])
        for symbol, minutes in minutes_by_symbol.items():
            self._note_committed_1m_candles(symbol, minutes)

    def _note_committed_1m_candles(self, symbol: str, minutes: Iterable[datetime]) -> None:
        """Bump source generation, trim clean catchup bounds, and wake parked repairs.

        Args:
            symbol: Canonical symbol whose committed 1m plane changed.
            minutes: Minute open timestamps inserted or revised for ``symbol``.
        """
        minute_set = set(minutes)
        if not minute_set:
            return
        self._candle_source_version_by_symbol[symbol] = (
            self._candle_source_version_by_symbol.get(symbol, 0) + 1
        )
        self._bump_pending_repair_source_versions(symbol, minute_set)
        self._invalidate_catchup_clean_windows(symbol, minute_set)
        self._wake_waiting_candle_repairs(symbol, minute_set)

    @staticmethod
    def _minutes_intersect_window(key: _CandleRepairKey, minutes: set[datetime]) -> bool:
        """Return whether any 1m open timestamp falls within ``key``'s window."""
        window_end = key.window_begin + timedelta(seconds=window_seconds(key.timeframe))
        return any(key.window_begin <= minute < window_end for minute in minutes)

    def _bump_pending_repair_source_versions(self, symbol: str, minutes: set[datetime]) -> None:
        """Advance per-key source versions for repairs intersecting ``minutes``."""
        pending_keys = self._pending_candle_repairs_by_symbol.get(symbol)
        if not pending_keys:
            return
        for key in pending_keys:
            pending = self._pending_candle_repairs.get(key)
            if pending is not None and self._minutes_intersect_window(key, minutes):
                pending.source_version += 1

    def _wake_waiting_candle_repairs(self, symbol: str, minutes: set[datetime]) -> None:
        """Unpark repairs waiting for 1m inputs within windows intersecting ``minutes``.

        Args:
            symbol: Canonical symbol whose 1m data committed.
            minutes: Newly committed or corrected complete 1m minute opens.
        """
        waiting = self._waiting_candle_repairs_by_symbol.get(symbol)
        if not waiting:
            return
        woke = False
        for key in list(waiting):
            if not self._minutes_intersect_window(key, minutes):
                continue
            woke = self._resume_parked_candle_repair(key) or woke
        if woke:
            self._candle_repair_event.set()

    def _resume_parked_candle_repair(self, key: _CandleRepairKey) -> bool:
        """Clear waiting state on one parked repair so it becomes immediately due."""
        pending = self._pending_candle_repairs.get(key)
        if pending is None or not pending.waiting_for_source:
            self._unpark_candle_repair(key, None)
            return False
        self._unpark_candle_repair(key, pending)
        pending.retry_at = -math.inf
        pending.recovery_retry_at = -math.inf
        pending.missing_source_attempts = 0
        pending.last_repair_round = -1
        self._track_repair_plan_update(key, pending)
        return True

    @staticmethod
    def _symbol_clean_spread_s(symbol: str) -> float:
        """Return deterministic per-symbol jitter in seconds up to the slow-check spread."""
        bucket = zlib.crc32(symbol.encode()) % int(_PARKED_REPAIR_SLOW_SPREAD_S * 1000)
        return bucket / 1000.0

    def _park_candle_repair_for_source(
        self, key: _CandleRepairKey, pending: _PendingCandleRepair
    ) -> None:
        """Park a missing-source repair on 15s checks while announceable, then ~10m+spread.

        Args:
            key: Repair key missing complete 1m source rows.
            pending: Active pending repair state for ``key``.
        """
        now_mono = monotonic()
        if pending.first_missing_source_at is None:
            pending.first_missing_source_at = now_mono
        pending.waiting_for_source = True
        pending.retry_at = -math.inf
        if self._voided_candle_window_is_current(key):
            pending.recovery_retry_at = now_mono + _RECOVERED_CANDLE_RETRY_S
        else:
            pending.recovery_retry_at = (
                now_mono + _PARKED_REPAIR_SLOW_RETRY_S + self._symbol_clean_spread_s(key.symbol)
            )
        self._waiting_candle_repairs_by_symbol.setdefault(key.symbol, set()).add(key)
        self._next_candle_repair_at = min(self._next_candle_repair_at, pending.recovery_retry_at)

    def _unpark_candle_repair(
        self, key: _CandleRepairKey, pending: _PendingCandleRepair | None = None
    ) -> None:
        """Clear source-wait indexing for one repair key.

        Args:
            key: Repair key being resumed, refreshed, or dropped.
            pending: Optional pending object to clear the wait flag on.
        """
        if pending is not None:
            pending.waiting_for_source = False
            pending.recovery_retry_at = -math.inf
        waiting = self._waiting_candle_repairs_by_symbol.get(key.symbol)
        if waiting is not None:
            waiting.discard(key)
            if not waiting:
                del self._waiting_candle_repairs_by_symbol[key.symbol]

    def _invalidate_catchup_clean_windows(self, symbol: str, minutes: set[datetime]) -> None:
        """Drop cached clean catchup windows intersecting any committed 1m minute.

        Live commits for open higher-timeframe windows match no closed cached
        entry, leaving all previously verified clean history intact. Uses the
        per-symbol tracked timeframe set to avoid scanning cached windows on
        every committed minute.

        Args:
            symbol: Canonical symbol whose 1m data committed.
            minutes: Committed complete 1m minute opens.
        """
        clean = self._catchup_clean_windows.get(symbol)
        if not clean:
            return
        cached_timeframes = self._catchup_clean_timeframes.get(symbol)
        if cached_timeframes is None:
            cached_timeframes = {timeframe for timeframe, _begin in clean}
            self._catchup_clean_timeframes[symbol] = cached_timeframes
        for minute in minutes:
            for timeframe in cached_timeframes:
                window_begin = CandleAggregator._floor(minute, window_seconds(timeframe))
                clean.pop((timeframe, window_begin), None)
        if not clean:
            del self._catchup_clean_windows[symbol]
            self._catchup_clean_timeframes.pop(symbol, None)

    def _resolve_candle_repair_output(self, sequence: int, *, committed: bool) -> None:
        """Resolve one output acknowledgement without clearing a newer input generation."""
        key = self._candle_repair_output_keys.pop(sequence, None)
        if key is None:
            return
        pending = self._pending_candle_repairs.get(key)
        if pending is None or pending.output_sequence != sequence:
            return
        pending.output_sequence = None
        if committed:
            self._drop_pending_candle_repair(key)
        elif self._record_failed_candle_repair_attempt(key, pending.required_sequence):
            self._candle_repair_event.set()

    def _retry_timed_out_candle_write(self, exc: Exception) -> bool:
        """Keep a statement-timed-out candle write for a bounded number of retries.

        Args:
            exc: Failure of the candle write.

        Returns:
            True when the batch should be held for writer recovery; False when
            the failure is not a statement timeout or the retries are used up.
        """
        if _database_sqlstate(exc) != _CANDLE_STATEMENT_TIMEOUT_SQLSTATE:
            return False
        if self._candle_timeout_retries >= _CANDLE_WRITER_TIMEOUT_MAX_RETRIES:
            self._candle_timeout_retries = 0
            return False
        self._candle_timeout_retries += 1
        return True

    def _evict_candle_write(self, row: CandleUpsertRow) -> None:
        """Drop the oldest queued row that a full write queue pushed out, and count it.

        Args:
            row: Candle row evicted before the writer reached it.
        """
        self._candle_rows_lost += 1
        self._forget_candle_write_sequence(row)

    def _lose_candle_writes(self, rows: list[CandleUpsertRow], exc: Exception) -> None:
        """Drop rows that will not be retried, and count them for the heartbeat.

        Args:
            rows: Candle rows the writer gives up on.
            exc: The failure that ended them.
        """
        self._candle_rows_lost += len(rows)
        logger.error(
            f"candle writer dropped {len(rows)} rows without a commit "
            f"(SQLSTATE={_database_sqlstate(exc)}, total lost={self._candle_rows_lost}): {exc}"
        )
        self._forget_candle_writes(rows)

    def _forget_candle_writes(self, rows: list[CandleUpsertRow]) -> None:
        """Forget queued rows that the writer dropped without a commit.

        Args:
            rows: Candle rows that will not be retried.
        """
        for row in rows:
            self._forget_candle_write_sequence(row)

    def _drop_uncommitted_candle_write_dependents(self, sequence: int) -> None:
        """Remove repair gates that waited on an uncommitted candle write.

        Args:
            sequence: Forgotten write sequence that did not commit.
        """
        late_keys = {
            late_key
            for late_key, pending in self._pending_late_candle_drops.items()
            if pending.write_sequence == sequence
        }
        repair_keys = {
            key
            for key, pending in self._pending_candle_repairs.items()
            if pending.required_sequence == sequence
        }
        for late_key in late_keys:
            repair_keys.update(self._pending_late_candle_drops[late_key].repair_keys)
        if not late_keys and not repair_keys:
            return
        for repair_key in repair_keys:
            pending_repair = self._pop_pending_candle_repair(repair_key)
            if pending_repair is not None:
                self._forget_candle_repair_output(pending_repair)
            self._repair_drop_key_by_repair_key.pop(repair_key, None)
        for late_key in late_keys:
            self._pop_pending_late_candle_drop(late_key)
        for pending in self._pending_late_candle_drops.values():
            pending.repair_keys.difference_update(repair_keys)
        self._committed_candle_write_sequences.discard(sequence)
        logger.warning(
            f"abandoned candle repairs for uncommitted correction write: "
            f"sequence={sequence} repairs={len(repair_keys)} late_drops={len(late_keys)}; "
            "higher-timeframe rows resync on the next correction or manual backfill"
        )

    async def _native_finalize_flush_loop(self, exchange: MarketDataExchange) -> None:
        """Release native bars whose window has ended (illiquid/stalled symbols).

        Mirrors :meth:`_candle_flush_loop`'s scaffolding but for the native-1m
        finalizer: every :data:`_NATIVE_FINALIZE_INTERVAL_S` it asks the
        finalizer to release any held window ended past the grace and enqueues
        each for persistence. It ticks far more often than the higher-TF flush
        because a 1m bar is short enough that the cadence, not the grace, was
        deciding how late it landed. Runs for every native-candle publisher (not only
        forward-fill venues) so a symbol that stops trading still gets its last
        bar persisted. One bad tick is logged and never kills the loop.

        Args:
            exchange: Exchange name for provenance / persist-policy lookup.
        """
        exchange_label = self._get_exchange_name()
        while self.running:
            try:
                await asyncio.sleep(_NATIVE_FINALIZE_INTERVAL_S)
                if not self.running:
                    break
                if self._native_finalizer is None:
                    continue
                self._enqueue_finalized_candles(
                    self._native_finalizer.flush(datetime.now(UTC)), exchange, exchange_label
                )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Native candle finalize flush loop error: {e}")

    async def _candle_flush_loop(self, exchange: MarketDataExchange) -> None:
        """Drive the time-driven higher-TF candle flush (Phase 1b forward-fill).

        Started only when higher timeframes are synthesized and
        ``candle_forward_fill`` is enabled, the full minute grid is active or the
        venue seals its closed sessions. Every :data:`_CANDLE_FLUSH_INTERVAL_S` it
        collects the bars of :meth:`_flush_ended_windows`, which by default seals
        any wall-clock-ended higher-TF window and forward-fills empty windows, then
        publishes each resulting bar exactly like the live fold path — which means
        published AND persisted:
        :meth:`_publish_synthesized_candle` enqueues a ``source='synthesized'``
        row under the same persist gate as the native path. One bad tick is
        logged and never kills the loop, mirroring :meth:`_heartbeat_loop`.

        With minute completion active this loop becomes a safety net rather than
        the routine path: a dense 1m plane leaves no higher-TF window empty, so
        the forward-fill branch only fires across an outage.

        While completion follows the consumer its ticks do nothing: every mark
        seals and fills inline, so the wall clock never gets ahead of the queue.
        A tick only reads the completion state and never moves it, see
        :meth:`_wall_clock_flush_due`.

        Args:
            exchange: Exchange name for message provenance.
        """
        while self.running:
            try:
                await asyncio.sleep(_CANDLE_FLUSH_INTERVAL_S)
                if not self.running:
                    break
                if self._candle_aggregator is None or not self._wall_clock_flush_due():
                    continue
                flushed = self._flush_ended_windows(self._candle_aggregator, datetime.now(UTC))
                self._drain_aggregator_repair_signals()
                for tf_label, synth in flushed:
                    await self._publish_synthesized_candle(synth, exchange, tf_label)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Candle flush loop error: {e}")

    def _pop_aggregator_late_drops(self) -> list[LateCandleDrop]:
        """Drain late-drop signals from the configured real aggregator.

        Returns:
            Late-drop signals, or an empty list when synthesis is not active.
        """
        aggregator = self._candle_aggregator
        if isinstance(aggregator, CandleAggregator):
            return aggregator.pop_late_drops()
        return []

    def _pop_aggregator_seeded_incomplete_windows(self) -> list[SeededIncompleteWindow]:
        """Drain seeded-incomplete close signals from the configured aggregator.

        Returns:
            Suppressed seeded windows that should be count-gated against the
            persisted 1m plane.
        """
        aggregator = self._candle_aggregator
        if isinstance(aggregator, CandleAggregator):
            return aggregator.pop_seeded_incomplete_windows()
        return []

    def _drain_aggregator_repair_signals(self) -> None:
        """Drain pure aggregator repair signals into publisher repair queues.

        A live window withheld for lack of a full minute grid goes to the same
        voided-window recovery as a window lost to a feed break, which admits
        only windows whose minutes the venue's history can supply.
        """
        self._record_late_candle_drops(self._pop_aggregator_late_drops())
        self._record_seeded_incomplete_window_repairs(
            self._pop_aggregator_seeded_incomplete_windows()
        )
        aggregator = self._candle_aggregator
        voids = aggregator.pop_grid_voids() if isinstance(aggregator, CandleAggregator) else []
        keys = [_CandleRepairKey(symbol, timeframe, begin) for symbol, timeframe, begin in voids]
        if keys:
            self._recover_voided_candle_windows(keys)

    def _configure_candle_grid(self, aggregator: CandleAggregator) -> None:
        """Switch the aggregator to full-grid mode where the 1m plane states quiet minutes.

        The base publisher's 1m plane does not, so its aggregator keeps the
        trust-on-open rule.

        Args:
            aggregator: The freshly built aggregator.
        """

    def _record_late_candle_drops(self, drops: list[LateCandleDrop]) -> None:
        """Remember late drops until a matching correction write commits.

        Args:
            drops: Pure late-drop signals drained from the aggregator.
        """
        for drop in drops:
            key = _LateCandleDropKey(drop.symbol, drop.minute)
            if key in self._pending_late_candle_drops:
                continue
            if len(self._pending_late_candle_drops) >= _CANDLE_REPAIR_PENDING_MAX:
                dropped = next(iter(self._pending_late_candle_drops))
                self._drop_late_candle_drop(dropped)
                logger.error(
                    f"late candle repair queue exceeded {_CANDLE_REPAIR_PENDING_MAX}; "
                    f"dropped oldest late signal symbol={dropped.symbol} "
                    f"minute={dropped.minute.isoformat()}"
                )
            self._set_pending_late_candle_drop(key, _PendingLateCandleDrop())
            self._bind_deferred_seed_late_drop(key)

    def _record_seeded_incomplete_window_repairs(
        self, windows: list[SeededIncompleteWindow]
    ) -> None:
        """Schedule source-gated repairs for suppressed seeded windows.

        Args:
            windows: Pure seeded incomplete close signals drained from the
                aggregator.
        """
        for window in windows:
            key = _CandleRepairKey(window.symbol, window.timeframe, window.window_begin)
            self._schedule_seeded_incomplete_candle_repair_key(key, window.counted_minutes)

    def _bind_enqueued_corrections_to_late_drops(
        self, enqueued: list[_EnqueuedCandleWrite]
    ) -> None:
        """Bind complete 1m writes to matching late-drop repair work.

        Args:
            enqueued: Candle writes accepted by the writer queue.
        """
        for item in enqueued:
            row = item.row
            if row["timeframe"] != "1m" or not row["complete"]:
                continue
            late_key = _LateCandleDropKey(item.native_symbol, row["open_at"])
            self._record_deferred_seed_minute_write(late_key, item.sequence)
            pending = self._pending_late_candle_drops.get(late_key)
            if pending is None:
                continue
            self._replace_candle_write_sequence_reference(pending.write_sequence, item.sequence)
            pending.write_sequence = item.sequence
            self._schedule_late_candle_repairs(late_key, item.sequence)

    def _record_deferred_seed_minute_write(
        self, late_key: _LateCandleDropKey, sequence: int
    ) -> None:
        """Retain complete 1m write sequences arriving while startup replay is pending."""
        aggregator = self._candle_aggregator
        if not (
            isinstance(aggregator, DeferredCandleAggregator) and aggregator.seed_replay_pending
        ):
            return
        previous = self._deferred_seed_minute_writes.get(late_key)
        self._replace_candle_write_sequence_reference(previous, sequence)
        self._deferred_seed_minute_writes[late_key] = sequence

    def _bind_deferred_seed_late_drop(self, late_key: _LateCandleDropKey) -> None:
        """Bind a replayed late drop to a 1m correction enqueued or committed during seed."""
        sequence = self._deferred_seed_minute_writes.get(late_key)
        if sequence is None:
            return
        pending = self._pending_late_candle_drops[late_key]
        self._replace_candle_write_sequence_reference(pending.write_sequence, sequence)
        pending.write_sequence = sequence
        self._schedule_late_candle_repairs(late_key, sequence)

    def _forget_deferred_seed_minute_write(self, sequence: int) -> None:
        """Drop deferred seed write bindings whose 1m row left the queue uncommitted."""
        expired = [
            key
            for key, tracked_seq in self._deferred_seed_minute_writes.items()
            if tracked_seq == sequence
        ]
        for key in expired:
            del self._deferred_seed_minute_writes[key]
            self._replace_candle_write_sequence_reference(sequence, None)

    def _clear_deferred_seed_minute_writes(self) -> None:
        """Release all deferred seed 1m write references once startup replay finishes."""
        if not self._deferred_seed_minute_writes:
            return
        sequences = list(self._deferred_seed_minute_writes.values())
        self._deferred_seed_minute_writes.clear()
        for sequence in sequences:
            self._replace_candle_write_sequence_reference(sequence, None)

    def _schedule_late_candle_repairs(
        self, late_key: _LateCandleDropKey, required_sequence: int
    ) -> None:
        """Schedule higher-timeframe repairs for one late drop and correction.

        Args:
            late_key: Late 1m drop key.
            required_sequence: Exact correction write sequence that must commit.
        """
        aggregator = self._candle_aggregator
        pending_drop = self._pending_late_candle_drops.get(late_key)
        if aggregator is None or pending_drop is None:
            return
        for timeframe in aggregator.timeframes:
            begin = CandleAggregator._floor(
                late_key.minute, aggregator.timeframe_seconds(timeframe)
            )
            repair_key = _CandleRepairKey(late_key.symbol, timeframe, begin)
            self._schedule_candle_repair_key(repair_key, required_sequence, late_key)

    def _schedule_seeded_incomplete_candle_repair_key(
        self,
        key: _CandleRepairKey,
        counted_minutes: frozenset[datetime],
        *,
        historical_only: bool = False,
        revised: bool = False,
    ) -> None:
        """Add or refresh one pending repair gated on its expected source minutes.

        A pending repair is matched to its result by object identity. A revised
        source minute leaves the set of minutes unchanged, so the refresh
        stores a new pending object: an attempt that already read the old
        minute then finishes against the old object and cannot clear the new
        request, which runs again.

        Args:
            key: Synthesized candle natural key to repair.
            counted_minutes: Distinct complete 1m minutes folded live or from
                the seed before the bucket was suppressed.
            historical_only: Persist repair output directly, and publish it only
                for a window voided by a feed break that is still recent.
            revised: Whether a source minute in this window changed, requiring
                a new pending object so an earlier attempt cannot clear the
                refreshed request.
        """
        pending = self._pending_candle_repairs.get(key)
        if pending is not None:
            changed = historical_only and not pending.historical_only
            pending.historical_only = pending.historical_only or historical_only
            previous_minutes = pending.expected_source_minutes
            if previous_minutes is None:
                self._forget_candle_repair_output(pending)
                pending.expected_source_minutes = counted_minutes
                pending.expected_minute_count = len(counted_minutes)
                pending.last_observed_minute_count = None
                pending.attempts = 0
                pending.missing_source_attempts = 0
                pending.first_missing_source_at = None
                pending.retry_at = -math.inf
                pending.last_repair_round = -1
                self._unpark_candle_repair(key, pending)
                pending.historical_grid_ready = None
                pending.historical_window_end = None
                changed = True
            else:
                merged_minutes = previous_minutes | counted_minutes
                if merged_minutes != previous_minutes:
                    self._forget_candle_repair_output(pending)
                    pending.expected_source_minutes = frozenset(merged_minutes)
                    pending.expected_minute_count = len(merged_minutes)
                    pending.last_observed_minute_count = None
                    pending.attempts = 0
                    pending.missing_source_attempts = 0
                    pending.first_missing_source_at = None
                    self._unpark_candle_repair(key, pending)
                    pending.historical_grid_ready = None
                    pending.historical_window_end = None
                    changed = True
            if revised:
                self._forget_candle_repair_output(pending)
                self._unpark_candle_repair(key)
                self._set_pending_candle_repair(
                    key,
                    replace(
                        pending,
                        attempts=0,
                        missing_source_attempts=0,
                        first_missing_source_at=None,
                        last_observed_minute_count=None,
                        revised=True,
                        waiting_for_source=False,
                        recovery_retry_at=-math.inf,
                        last_repair_round=-1,
                        historical_grid_ready=None,
                        historical_window_end=None,
                    ),
                )
            elif changed:
                self._track_repair_plan_update(key, pending)
            self._candle_repair_event.set()
            return
        if not self._make_room_for_candle_repair(key):
            return
        self._set_pending_candle_repair(
            key,
            _PendingCandleRepair(
                expected_minute_count=len(counted_minutes),
                expected_source_minutes=counted_minutes,
                historical_only=historical_only,
                revised=revised,
            ),
        )
        self._candle_repair_event.set()

    def _schedule_candle_repair_key(
        self, key: _CandleRepairKey, required_sequence: int, late_key: _LateCandleDropKey
    ) -> None:
        """Add or refresh one debounced synthesized-candle repair key.

        Args:
            key: Synthesized candle natural key to repair.
            required_sequence: Exact correction write sequence that must commit.
            late_key: Late 1m drop this repair came from.
        """
        pending = self._pending_candle_repairs.get(key)
        if pending is not None:
            if pending.required_sequence is None or pending.required_sequence < required_sequence:
                previous_sequence = pending.required_sequence
                self._unlink_repair_from_late_drop(key)
                self._replace_candle_write_sequence_reference(previous_sequence, required_sequence)
                self._update_repair_sequence_index(key, previous_sequence, required_sequence)
                pending.required_sequence = required_sequence
                self._forget_candle_repair_output(pending)
                pending.attempts = 0
                pending.missing_source_attempts = 0
                pending.first_missing_source_at = None
                pending.retry_at = -math.inf
                self._unpark_candle_repair(key, pending)
                pending.last_repair_round = -1
                self._link_repair_to_late_drop(key, late_key)
                self._track_repair_plan_update(key, pending)
            self._candle_repair_event.set()
            return
        if not self._make_room_for_candle_repair(key):
            return
        self._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence))
        self._link_repair_to_late_drop(key, late_key)
        self._candle_repair_event.set()

    def _candle_repair_key_protected(self, key: _CandleRepairKey) -> bool:
        """Return whether a full repair queue must keep this key over unprotected ones.

        Nothing is protected here. A venue whose strategies read some symbols
        overrides it, so a burst of repairs for other symbols cannot evict theirs.

        Args:
            key: Pending or new repair key.

        Returns:
            False.
        """
        return False

    def _reclassify_candle_repair_protection(self) -> None:
        """Rebuild the unprotected-key index after the protection rule changed.

        Protection is decided at enqueue, so a key queued before a strategy
        started reading its symbol would otherwise stay evictable. The rebuild
        keeps queue order and runs once per roster refresh, not per key.
        """
        protected = self._candle_repair_key_protected
        self._unprotected_candle_repairs = collections.OrderedDict(
            (key, None) for key in self._pending_candle_repairs if not protected(key)
        )
        self._invalidate_candle_repair_plan()

    def _make_room_for_candle_repair(self, key: _CandleRepairKey) -> bool:
        """Free one slot for a new repair key when the queue is full.

        The victim is the oldest unprotected key, read in constant time from an
        ``OrderedDict`` index of the keys that were unprotected when queued (a
        plain dict's first key costs a walk over the slots its FIFO churn left
        behind),
        so admission stays cheap during a burst. Protection is decided once, at
        enqueue. When no unprotected key is queued, a protected new key evicts the oldest one, and an
        unprotected new key is refused instead, so a feed break that voids
        windows for every symbol can never push out the windows strategies read.

        Args:
            key: New repair key that needs a slot.

        Returns:
            True when the key may be queued.
        """
        if len(self._pending_candle_repairs) < _CANDLE_REPAIR_PENDING_MAX:
            return True
        victim = next(iter(self._unprotected_candle_repairs), None)
        if victim is None and not self._candle_repair_key_protected(key):
            logger.error(
                f"candle repair queue exceeded {_CANDLE_REPAIR_PENDING_MAX} with protected keys only; "
                f"refused key symbol={key.symbol} timeframe={key.timeframe} "
                f"window={key.window_begin.isoformat()}"
            )
            return False
        dropped = next(iter(self._pending_candle_repairs)) if victim is None else victim
        self._drop_pending_candle_repair(dropped)
        logger.error(
            f"candle repair queue exceeded {_CANDLE_REPAIR_PENDING_MAX}; "
            f"dropped oldest {'protected' if victim is None else 'unprotected'} key "
            f"symbol={dropped.symbol} timeframe={dropped.timeframe} "
            f"window={dropped.window_begin.isoformat()}"
        )
        return True

    def _link_repair_to_late_drop(
        self, key: _CandleRepairKey, late_key: _LateCandleDropKey
    ) -> None:
        """Record which late drop owns a repair key.

        Args:
            key: Repair key.
            late_key: Late-drop key.
        """
        self._repair_drop_key_by_repair_key[key] = late_key
        pending_drop = self._pending_late_candle_drops.get(late_key)
        if pending_drop is not None:
            pending_drop.repair_keys.add(key)

    def _unlink_repair_from_late_drop(self, key: _CandleRepairKey) -> None:
        """Remove a repair key from its owning late-drop record.

        Args:
            key: Repair key to unlink.
        """
        late_key = self._repair_drop_key_by_repair_key.pop(key, None)
        if late_key is None:
            return
        pending_drop = self._pending_late_candle_drops.get(late_key)
        if pending_drop is None:
            return
        pending_drop.repair_keys.discard(key)
        if not pending_drop.repair_keys and pending_drop.write_sequence is not None:
            self._pop_pending_late_candle_drop(late_key)

    def _drop_pending_candle_repair(self, key: _CandleRepairKey) -> None:
        """Drop one pending repair and unlink its late-drop owner.

        Args:
            key: Repair key to remove.
        """
        pending = self._pop_pending_candle_repair(key)
        if pending is not None:
            self._forget_candle_repair_output(pending)
        self._unlink_repair_from_late_drop(key)
        self._voided_candle_windows.discard(key)

    def _forget_candle_repair_output(self, pending: _PendingCandleRepair) -> None:
        """Unlink an obsolete output while its writer row keeps its own lifecycle."""
        if pending.output_sequence is not None:
            self._candle_repair_output_keys.pop(pending.output_sequence, None)
            pending.output_sequence = None

    def _drop_late_candle_drop(self, late_key: _LateCandleDropKey) -> None:
        """Drop one pending late signal and all repair keys it owns.

        Args:
            late_key: Late-drop key to remove.
        """
        pending_drop = self._pop_pending_late_candle_drop(late_key)
        if pending_drop is None:
            return
        for repair_key in tuple(pending_drop.repair_keys):
            pending_repair = self._pop_pending_candle_repair(repair_key)
            if pending_repair is not None:
                self._forget_candle_repair_output(pending_repair)
            self._repair_drop_key_by_repair_key.pop(repair_key, None)

    def _replace_candle_write_sequence_reference(
        self, previous: int | None, current: int | None
    ) -> None:
        """Transfer one pending dependency and release an unreferenced commit ack."""
        if previous == current:
            return
        references = self._candle_write_sequence_references
        if current is not None:
            references[current] = references.get(current, 0) + 1
        if previous is not None:
            remaining = references[previous] - 1
            if remaining:
                references[previous] = remaining
            else:
                del references[previous]
                self._cleanup_committed_candle_write_sequence(previous)

    def _update_repair_sequence_index(
        self, key: _CandleRepairKey, previous: int | None, current: int | None
    ) -> None:
        """Keep the reverse index from required write sequence to waiting repair keys."""
        if previous == current:
            return
        if previous is not None:
            waiting = self._candle_repair_keys_by_sequence.get(previous, set())
            waiting.discard(key)
            if not waiting:
                self._candle_repair_keys_by_sequence.pop(previous, None)
        if current is not None:
            self._candle_repair_keys_by_sequence.setdefault(current, set()).add(key)

    def _set_pending_candle_repair(
        self, key: _CandleRepairKey, pending: _PendingCandleRepair
    ) -> None:
        """Store a repair while accounting for its exact input dependency."""
        previous = self._pending_candle_repairs.get(key)
        previous_sequence = None if previous is None else previous.required_sequence
        self._replace_candle_write_sequence_reference(previous_sequence, pending.required_sequence)
        self._update_repair_sequence_index(key, previous_sequence, pending.required_sequence)
        self._pending_candle_repairs[key] = pending
        self._pending_candle_repairs_by_symbol.setdefault(key.symbol, set()).add(key)
        if previous is None and not self._candle_repair_key_protected(key):
            self._unprotected_candle_repairs[key] = None
        self._track_repair_plan_update(key, pending)

    def _pop_pending_candle_repair(self, key: _CandleRepairKey) -> _PendingCandleRepair | None:
        """Remove a repair and release its exact input dependency."""
        pending = self._pending_candle_repairs.pop(key, None)
        self._unprotected_candle_repairs.pop(key, None)
        self._unpark_candle_repair(key, pending)
        if pending is not None:
            self._replace_candle_write_sequence_reference(pending.required_sequence, None)
            self._update_repair_sequence_index(key, pending.required_sequence, None)
            symbol_repairs = self._pending_candle_repairs_by_symbol[key.symbol]
            symbol_repairs.discard(key)
            if not symbol_repairs:
                del self._pending_candle_repairs_by_symbol[key.symbol]
        return pending

    def _set_pending_late_candle_drop(
        self, key: _LateCandleDropKey, pending: _PendingLateCandleDrop
    ) -> None:
        """Store a late drop while accounting for its correction dependency."""
        previous = self._pending_late_candle_drops.get(key)
        self._replace_candle_write_sequence_reference(
            None if previous is None else previous.write_sequence, pending.write_sequence
        )
        self._pending_late_candle_drops[key] = pending

    def _pop_pending_late_candle_drop(
        self, key: _LateCandleDropKey
    ) -> _PendingLateCandleDrop | None:
        """Remove a late drop and release its correction dependency."""
        pending = self._pending_late_candle_drops.pop(key, None)
        if pending is not None:
            self._replace_candle_write_sequence_reference(pending.write_sequence, None)
        return pending

    def _cleanup_committed_candle_write_sequence(self, sequence: int | None) -> None:
        """Forget an exact commit ack once no pending repair needs it.

        Args:
            sequence: Candle write sequence to consider for cleanup, or
                ``None`` for count-only repairs.
        """
        if sequence is None:
            return
        if self._candle_write_sequence_references.get(sequence, 0) > 0:
            return
        self._committed_candle_write_sequences.discard(sequence)

    async def _candle_repair_loop(self, exchange: MarketDataExchange) -> None:
        """Run debounced durable re-derivation for late 1m corrections.

        Args:
            exchange: Exchange name for synthesized repair publication.
        """
        seed_task = self._candle_seed_task
        if seed_task is not None:
            await asyncio.shield(seed_task)
        while self.running:
            try:
                await self._wait_for_candle_repair()
                if not self.running:
                    break
                await self._run_due_candle_repairs(exchange)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._candle_repair_backlog = False
                logger.error(f"Candle repair loop error: {e}")

    async def _wait_for_candle_repair(self) -> None:
        """Yield between ready batches and debounce signals when the queue has caught up."""
        if self._candle_repair_backlog:
            self._candle_repair_event.clear()
            await asyncio.sleep(0)
            return
        deadline = self._next_candle_repair_at
        if deadline == math.inf:
            await self._candle_repair_event.wait()
        else:
            try:
                async with asyncio.timeout(deadline - monotonic()):
                    await self._candle_repair_event.wait()
            except TimeoutError:
                return
        self._candle_repair_event.clear()
        await asyncio.sleep(_CANDLE_REPAIR_DEBOUNCE_S)

    async def _run_due_candle_repairs(self, exchange: MarketDataExchange) -> None:
        """Repair ready keys, rechecking priority between recovery batches.

        Args:
            exchange: Exchange name for synthesized repair publication.
        """
        previous_deadline = self._next_candle_repair_at
        self._next_candle_repair_at = math.inf
        strategy_symbols = self._candle_repair_priority_symbols()
        priority_deadline = self._next_candle_repair_at
        self._next_candle_repair_at = min(previous_deadline, priority_deadline)
        if strategy_symbols is None:
            groups = list(self._due_candle_repair_groups().values())
        else:
            groups = self._next_prioritized_candle_repair_batch(strategy_symbols, priority_deadline)
        if groups:
            await self._run_candle_repair_groups((groups,), exchange, len(groups))

    def _invalidate_candle_repair_plan(self) -> None:
        """Drop cached round structures so the next repair batch rescans once."""
        self._repair_round_strategy.clear()
        self._repair_round_recent.clear()
        self._repair_round_ordinary.clear()
        self._repair_round_heap_seq = 0
        self._repair_round_next_ready_at = math.inf
        self._repair_round_has_deferred_retries = False
        self._repair_round_strategy_symbols = ()
        self._repair_round_dirty = True

    def _has_cached_repair_round(self) -> bool:
        """Return whether any tier deque still holds work for the current round.

        Returns:
            True when at least one cached tier deque is non-empty.
        """
        return bool(
            self._repair_round_strategy or self._repair_round_recent or self._repair_round_ordinary
        )

    def _track_repair_plan_update(
        self, key: _CandleRepairKey, pending: _PendingCandleRepair
    ) -> None:
        """Keep the cached round plan consistent without rescanning pending repairs.

        Args:
            key: Repair key just stored, updated, or unblocked by a commit.
            pending: Pending repair state stored for ``key``.
        """
        if self._repair_round_dirty:
            return
        now_mono = monotonic()
        retry_at = max(pending.retry_at, pending.recovery_retry_at)
        ready_sequence = (
            pending.required_sequence is None
            or pending.required_sequence in self._committed_candle_write_sequences
        )
        if ready_sequence and retry_at <= now_mono:
            if pending.last_repair_round == self._candle_repair_round:
                self._repair_round_has_deferred_retries = True
                return
            self._enqueue_cached_repair_group(key, pending)
            return
        if retry_at > now_mono:
            self._repair_round_next_ready_at = min(self._repair_round_next_ready_at, retry_at)

    def _enqueue_cached_repair_group(
        self, key: _CandleRepairKey, pending: _PendingCandleRepair
    ) -> None:
        """Insert one ready repair into its matching priority tier in O(log K) or O(1)."""
        group: _CandleRepairGroup = [
            (key, pending.required_sequence, pending.expected_source_minutes)
        ]
        if key in self._voided_candle_windows:
            expires_at = self._voided_candle_announcement_expiry(key, datetime.now(UTC))
            if expires_at is not None:
                target = (
                    self._repair_round_strategy
                    if key.symbol in self._repair_round_strategy_symbols
                    else self._repair_round_recent
                )
                seq = self._repair_round_heap_seq
                self._repair_round_heap_seq += 1
                heapq.heappush(target, (expires_at, seq, group))
                return
        self._repair_round_ordinary.append(group)

    def _build_prioritized_heap(
        self, timed_entries: list[tuple[datetime, _CandleRepairEntry]]
    ) -> list[_PrioritizedRepairHeapItem]:
        """Pack classified voided entries into a min-heap preserving expiry and tie order."""
        heap: list[_PrioritizedRepairHeapItem] = []
        for expires_at, entry in timed_entries:
            seq = self._repair_round_heap_seq
            self._repair_round_heap_seq += 1
            heap.append((expires_at, seq, [entry]))
        heapq.heapify(heap)
        return heap

    def _rebuild_candle_repair_plan(
        self, strategy_symbols: Container[str], priority_deadline: float
    ) -> None:
        """Build prioritized round heaps and deque in a single scan over pending repairs.

        Args:
            strategy_symbols: Native symbols read by running strategies.
            priority_deadline: Next strategy-roster retry deadline to preserve.
        """
        groups = list(self._due_candle_repair_groups().values())
        self._next_candle_repair_at = min(self._next_candle_repair_at, priority_deadline)
        remaining = self._untried_candle_repair_groups(groups)
        if groups and not remaining:
            self._candle_repair_round += 1
            remaining = groups
        self._repair_round_has_deferred_retries = sum(len(group) for group in remaining) < sum(
            len(group) for group in groups
        )
        self._repair_round_strategy_symbols = strategy_symbols
        self._repair_round_heap_seq = 0
        strategy_timed, recent_timed, ordinary = self._partition_candle_repair_groups(
            remaining, strategy_symbols
        )
        self._repair_round_strategy = self._build_prioritized_heap(strategy_timed)
        self._repair_round_recent = self._build_prioritized_heap(recent_timed)
        self._repair_round_ordinary = collections.deque(ordinary)
        self._repair_round_dirty = False

    def _next_prioritized_candle_repair_batch(
        self, strategy_symbols: Container[str], priority_deadline: float
    ) -> list[_CandleRepairGroup]:
        """Take one bounded batch from the cached round plan, rebuilding only when needed.

        Args:
            strategy_symbols: Native symbols read by running strategies.
            priority_deadline: Next strategy-roster retry deadline to preserve.

        Returns:
            Up to ``_CANDLE_REPAIR_MAX_CONCURRENCY`` live groups from the highest tier.
        """
        rebuilt = False
        if (
            self._repair_round_dirty
            or strategy_symbols != self._repair_round_strategy_symbols
            or monotonic() >= self._repair_round_next_ready_at
            or not self._has_cached_repair_round()
        ):
            self._rebuild_candle_repair_plan(strategy_symbols, priority_deadline)
            rebuilt = True
        batch = self._pop_cached_repair_batch()
        if not batch and not rebuilt and self._pending_candle_repairs:
            self._rebuild_candle_repair_plan(strategy_symbols, priority_deadline)
            batch = self._pop_cached_repair_batch()
        for entries in batch:
            for key, _, _ in entries:
                self._pending_candle_repairs[key].last_repair_round = self._candle_repair_round
        self._candle_repair_backlog = bool(batch) and (
            self._has_cached_repair_round() or self._repair_round_has_deferred_retries
        )
        return batch

    def _pop_cached_repair_batch(self) -> list[_CandleRepairGroup]:
        """Pop up to one concurrency batch of live entries from the highest non-empty tier.

        Returns:
            Validated groups ready to execute now.
        """
        aggregator = self._candle_aggregator
        if aggregator is None:
            return []
        now_utc = datetime.now(UTC)
        context = _RepairPopContext(
            now_mono=monotonic(),
            now_utc=now_utc,
            settled_cutoff=now_utc - timedelta(seconds=self._candle_flush_grace_seconds()),
            aggregator=aggregator,
        )
        for heap in (self._repair_round_strategy, self._repair_round_recent):
            if not heap:
                continue
            batch = self._drain_prioritized_heap(heap, context)
            if batch:
                return batch
        if self._repair_round_ordinary:
            return self._drain_tier_queue(self._repair_round_ordinary, context)
        return []

    def _drain_prioritized_heap(
        self,
        heap: list[_PrioritizedRepairHeapItem],
        context: _RepairPopContext,
    ) -> list[_CandleRepairGroup]:
        """Pop live, still-eligible groups in earliest-expiry order up to the concurrency cap.

        Args:
            heap: Min-heap of ``(expires_at, seq, group)`` entries for one voided tier.
            context: Shared clock and aggregator snapshot for this batch pop.

        Returns:
            Up to ``_CANDLE_REPAIR_MAX_CONCURRENCY`` validated groups from ``heap``.
        """
        batch: list[_CandleRepairGroup] = []
        seen_keys: set[_CandleRepairKey] = set()
        while heap and len(batch) < _CANDLE_REPAIR_MAX_CONCURRENCY:
            _, _, group = heapq.heappop(heap)
            live = self._validate_cached_repair_group(group, True, context, seen_keys)
            if live:
                batch.append(live)
        return batch

    def _drain_tier_queue(
        self,
        queue: collections.deque[_CandleRepairGroup],
        context: _RepairPopContext,
    ) -> list[_CandleRepairGroup]:
        """Pop live, still-eligible groups from the ordinary deque up to the concurrency cap.

        Args:
            queue: Cached deque for the ordinary repair tier.
            context: Shared clock and aggregator snapshot for this batch pop.

        Returns:
            Up to ``_CANDLE_REPAIR_MAX_CONCURRENCY`` validated groups from ``queue``.
        """
        batch: list[_CandleRepairGroup] = []
        seen_keys: set[_CandleRepairKey] = set()
        while queue and len(batch) < _CANDLE_REPAIR_MAX_CONCURRENCY:
            group = queue.popleft()
            live = self._validate_cached_repair_group(group, False, context, seen_keys)
            if live:
                batch.append(live)
        return batch

    def _validate_cached_repair_group(
        self,
        group: _CandleRepairGroup,
        prioritized: bool,
        context: _RepairPopContext,
        seen_keys: set[_CandleRepairKey],
    ) -> _CandleRepairGroup:
        """Filter one cached group to entries that remain pending, ready and untried.

        Args:
            group: Cached repair entries sharing a symbol and window start.
            prioritized: Whether entries came from a recent voided tier.
            context: Shared clock and aggregator snapshot for this batch pop.
            seen_keys: Keys already accepted into the current batch to prevent duplicates.

        Returns:
            Entries still eligible to run in the current batch.
        """
        valid: _CandleRepairGroup = []
        for entry in group:
            key = entry[0]
            if key in seen_keys or not self._cached_entry_ready(entry, context):
                continue
            if (
                prioritized
                and self._voided_candle_announcement_expiry(key, context.now_utc) is None
            ):
                self._repair_round_ordinary.append([entry])
                continue
            seen_keys.add(key)
            valid.append(entry)
        return valid

    def _cached_entry_ready(
        self,
        entry: _CandleRepairEntry,
        context: _RepairPopContext,
    ) -> bool:
        """Check whether a cached entry still matches its live pending repair and is due.

        Args:
            entry: Cached ``(key, required_sequence, expected_source_minutes)`` tuple.
            context: Shared clock and aggregator snapshot for this batch pop.

        Returns:
            True when the entry is still valid, untried this round and ready to run.
        """
        key, required_sequence, expected_source_minutes = entry
        pending = self._pending_candle_repairs.get(key)
        if (
            pending is None
            or pending.output_sequence is not None
            or pending.required_sequence != required_sequence
            or pending.expected_source_minutes != expected_source_minutes
            or pending.last_repair_round == self._candle_repair_round
            or max(pending.retry_at, pending.recovery_retry_at) > context.now_mono
        ):
            return False
        if (
            pending.required_sequence is not None
            and pending.required_sequence not in self._committed_candle_write_sequences
        ):
            return False
        return self._candle_repair_window_ready(
            key, pending, context.aggregator, settled_cutoff=context.settled_cutoff
        )

    def _candle_repair_priority_symbols(self) -> Container[str] | None:
        """Return the strategy symbols for recovery batching when the venue enables it."""
        return None

    def _untried_candle_repair_groups(
        self, groups: list[_CandleRepairGroup]
    ) -> list[_CandleRepairGroup]:
        """Keep only the entries that have yet to run in the current round.

        Args:
            groups: Ready repairs in their original order.

        Returns:
            Nonempty groups of repairs whose turn is still pending.
        """
        remaining: list[_CandleRepairGroup] = []
        for group in groups:
            untried = [
                entry
                for entry in group
                if self._pending_candle_repairs[entry[0]].last_repair_round
                != self._candle_repair_round
            ]
            if untried:
                remaining.append(untried)
        return remaining

    def _partition_candle_repair_groups(
        self, groups: list[_CandleRepairGroup], strategy_symbols: Container[str]
    ) -> tuple[
        list[tuple[datetime, _CandleRepairEntry]],
        list[tuple[datetime, _CandleRepairEntry]],
        list[_CandleRepairGroup],
    ]:
        """Classify ready repairs into timed voided tiers and ordinary groups on one clock.

        Args:
            groups: Ready repairs in their original order.
            strategy_symbols: Native symbols read by running strategies.

        Returns:
            Timed strategy entries, timed recent entries, and ordinary groups.
        """
        if not self._voided_candle_windows:
            return [], [], groups
        now = datetime.now(UTC)
        strategy: list[tuple[datetime, _CandleRepairEntry]] = []
        recent: list[tuple[datetime, _CandleRepairEntry]] = []
        ordinary: list[_CandleRepairGroup] = []
        for group in groups:
            remaining: _CandleRepairGroup = []
            for entry in group:
                key = entry[0]
                expires_at = self._voided_candle_announcement_expiry(key, now)
                if expires_at is None:
                    remaining.append(entry)
                else:
                    priority = strategy if key.symbol in strategy_symbols else recent
                    priority.append((expires_at, entry))
            if remaining:
                ordinary.append(remaining)
        return strategy, recent, ordinary

    def _prioritize_candle_repair_groups(
        self, groups: list[_CandleRepairGroup], strategy_symbols: Container[str]
    ) -> tuple[list[_CandleRepairGroup], list[_CandleRepairGroup], list[_CandleRepairGroup]]:
        """Order recent voided strategy windows, other recent windows, and remaining work.

        Recent recoveries are independent so they can be ordered by expiry.
        Other entries retain their original grouping and order.

        Args:
            groups: Ready repairs in their original order.
            strategy_symbols: Native symbols read by running strategies.

        Returns:
            The three priority tiers, with expiration ties resolved by original queue order.
        """
        strategy, recent, ordinary = self._partition_candle_repair_groups(groups, strategy_symbols)
        return (
            [[entry] for _, entry in sorted(strategy, key=itemgetter(0))],
            [[entry] for _, entry in sorted(recent, key=itemgetter(0))],
            ordinary,
        )

    async def _run_candle_repair_groups(
        self,
        priorities: tuple[list[_CandleRepairGroup], ...],
        exchange: MarketDataExchange,
        batch_size: int,
    ) -> None:
        """Run the selected groups and keep the original generation through result handling.

        Args:
            priorities: Selected groups partitioned by priority.
            exchange: Exchange name for synthesized repair publication.
            batch_size: Maximum number of groups to schedule together.
        """
        generations = {
            key: self._pending_candle_repairs.get(key)
            for groups in priorities
            for entries in groups
            for key, _sequence, _minutes in entries
        }
        semaphore = asyncio.Semaphore(_CANDLE_REPAIR_MAX_CONCURRENCY)
        for groups in priorities:
            for batch in batched(groups, batch_size, strict=False):
                results = await asyncio.gather(
                    *(self._repair_candle_group(entries, exchange, semaphore) for entries in batch)
                )
                self._apply_candle_repair_results(results, generations)

    def _apply_candle_repair_results(
        self,
        results_by_group: list[list[_CandleRepairResult]],
        generations: dict[_CandleRepairKey, _PendingCandleRepair | None],
    ) -> None:
        """Apply repair outcomes only to the generation selected for that attempt.

        Args:
            results_by_group: Outcomes of the completed repair groups.
            generations: Pending objects at the time the groups were selected.
        """
        retry = False
        for results in results_by_group:
            for result in results:
                pending = self._pending_candle_repairs.get(result.key)
                if (
                    pending is None
                    or pending is not generations.get(result.key)
                    or pending.required_sequence != result.required_sequence
                    or pending.expected_source_minutes != result.expected_source_minutes
                ):
                    continue
                if result.done:
                    if result.output_sequence is None:
                        self._drop_pending_candle_repair(result.key)
                        self._cleanup_committed_candle_write_sequence(result.required_sequence)
                elif result.lock_sqlstate is None or not self._defer_candle_repair(
                    result.key, pending, result.lock_sqlstate
                ):
                    retry = (
                        self._record_failed_candle_repair_attempt(
                            result.key,
                            result.required_sequence,
                            missing_sources=result.missing_sources,
                            source_version=result.source_version,
                            slow_retry_fired=result.slow_retry_fired,
                        )
                        or retry
                    )
        if retry:
            self._candle_repair_event.set()

    def _defer_candle_repair(
        self, key: _CandleRepairKey, pending: _PendingCandleRepair, sqlstate: str
    ) -> bool:
        """Schedule a lock retry without charging the ordinary retry budget.

        Args:
            key: Synthesized candle affected by lock contention.
            pending: Current generation of the repair.
            sqlstate: PostgreSQL rollback code from the failed repair.

        Returns:
            True when the key was deferred, False when its deferral budget is exhausted.
        """
        deferred = pending.lock_deferrals < _CANDLE_REPAIR_LOCK_MAX_DEFERRALS
        if deferred:
            backoff = min(
                _CANDLE_REPAIR_LOCK_INITIAL_BACKOFF_S * 2**pending.lock_deferrals,
                _CANDLE_REPAIR_LOCK_MAX_BACKOFF_S,
            )
            pending.lock_deferrals += 1
            pending.retry_at = monotonic() + backoff
            self._next_candle_repair_at = min(self._next_candle_repair_at, pending.retry_at)
            message = "candle repair deferred by database lock contention"
        else:
            message = "candle repair database lock deferral limit reached"
        logger.warning(
            f"{message}: symbol={key.symbol} timeframe={key.timeframe} "
            f"window={key.window_begin.isoformat()} sqlstate={sqlstate}"
        )
        return deferred

    def _record_failed_candle_repair_attempt(
        self,
        key: _CandleRepairKey,
        required_sequence: int | None,
        *,
        missing_sources: bool = False,
        source_version: int = 0,
        slow_retry_fired: bool = False,
    ) -> bool:
        """Record a failed repair attempt and decide whether it may retry.

        Missing-source failures park without polling until new complete 1m
        source minutes arrive for ``key.symbol``, unless a source commit landed
        while the failed read was in flight. Event-driven retries otherwise wait
        through the debounce or recovery cadence.

        Args:
            key: Repair key that failed to produce a candle.
            required_sequence: Correction sequence used by the failed attempt,
                or ``None`` for count-only seeded repairs.
            missing_sources: True only when the database read succeeded and
                reported incomplete or missing 1m source minutes.
            source_version: Window-scoped 1m commit counter captured before the read.
            slow_retry_fired: Whether the in-flight read began as a due slow retry.

        Returns:
            True when the repair should retry immediately, False when parked,
            deferred, dropped, or superseded by a newer pending generation.
        """
        pending = self._pending_candle_repairs.get(key)
        if pending is None or pending.required_sequence != required_sequence:
            return False
        if missing_sources:
            return self._record_missing_source_repair_failure(
                key,
                pending,
                required_sequence,
                source_version,
                slow_retry_fired=slow_retry_fired,
            )
        if self._voided_candle_window_is_current(key):
            pending.recovery_retry_at = monotonic() + _RECOVERED_CANDLE_RETRY_S
            self._next_candle_repair_at = min(
                self._next_candle_repair_at, pending.recovery_retry_at
            )
            return False
        pending.attempts += 1
        total_max_attempts = (
            _SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS
            if pending.expected_source_minutes is not None
            else _CANDLE_REPAIR_MAX_ATTEMPTS
        )
        if pending.attempts < total_max_attempts:
            if self._candle_repair_backlog:
                pending.retry_at = monotonic() + _CANDLE_REPAIR_DEBOUNCE_S
                self._next_candle_repair_at = min(self._next_candle_repair_at, pending.retry_at)
            return True
        self._abandon_exhausted_candle_repair(key, pending, required_sequence)
        return False

    def _record_missing_source_repair_failure(
        self,
        key: _CandleRepairKey,
        pending: _PendingCandleRepair,
        required_sequence: int | None,
        source_version: int,
        *,
        slow_retry_fired: bool = False,
    ) -> bool:
        """Park missing-source repairs until 1m sources arrive, or retry if sources raced.

        Args:
            key: Repair key whose database read lacked complete 1m sources.
            pending: Pending repair entry for ``key``.
            required_sequence: Exact writer sequence gate, or ``None``.
            source_version: Window-scoped 1m commit counter before the failed DB read.
            slow_retry_fired: Whether this attempt entered as a due parked slow retry.

        Returns:
            True if an in-window 1m commit raced with the read and requires an
            immediate retry, False once parked or abandoned.
        """
        now_mono = monotonic()
        announceable = self._voided_candle_window_is_current(key)
        source_changed = pending.source_version != source_version
        if not announceable and not slow_retry_fired and not source_changed:
            pending.attempts += 1
            pending.missing_source_attempts += 1
        total_max_attempts = (
            _SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS
            if pending.expected_source_minutes is not None
            else _CANDLE_REPAIR_MAX_ATTEMPTS
        )
        if source_changed:
            self._unpark_candle_repair(key, pending)
            pending.missing_source_attempts = 0
            pending.last_repair_round = -1
            self._track_repair_plan_update(key, pending)
            return True
        if announceable:
            self._park_candle_repair_for_source(key, pending)
            return False
        age_expired = (
            pending.first_missing_source_at is not None
            and now_mono - pending.first_missing_source_at >= _PARKED_REPAIR_MAX_AGE_S
        )
        short_exhausted = (
            pending.historical_only
            and not pending.revised
            and pending.missing_source_attempts >= _HISTORICAL_REPAIR_MAX_ATTEMPTS
        )
        if not age_expired and not short_exhausted and pending.attempts < total_max_attempts:
            self._park_candle_repair_for_source(key, pending)
            return False
        self._abandon_exhausted_candle_repair(key, pending, required_sequence)
        return False

    def _abandon_exhausted_candle_repair(
        self,
        key: _CandleRepairKey,
        pending: _PendingCandleRepair,
        required_sequence: int | None,
    ) -> None:
        """Drop a repair after its retry budget is exhausted and log a warning.

        Args:
            key: Repair key that exceeded its retry limit.
            pending: Pending repair state being abandoned.
            required_sequence: Exact writer sequence gate to release, or ``None``.
        """
        self._drop_pending_candle_repair(key)
        self._cleanup_committed_candle_write_sequence(required_sequence)
        if pending.expected_source_minutes is not None:
            observed = (
                pending.last_observed_minute_count
                if pending.last_observed_minute_count is not None
                else 0
            )
            logger.warning(
                f"abandoned seeded incomplete candle repair after source-set gate: "
                f"symbol={key.symbol} timeframe={key.timeframe} "
                f"window={key.window_begin.isoformat()} "
                f"source_1m_count={observed}/{pending.expected_minute_count} "
                f"attempts={pending.attempts}; manual backfill required"
            )
            return
        logger.warning(
            f"abandoned candle repair after retry limit: symbol={key.symbol} "
            f"timeframe={key.timeframe} window={key.window_begin.isoformat()} "
            f"attempts={pending.attempts}; source 1m or synthesized persistence unavailable; "
            "manual backfill resyncs the synthesized window"
        )

    async def _drain_candle_repairs_on_shutdown(self, exchange: MarketDataExchange) -> None:
        """Drain committed and closed candle repairs during graceful shutdown.

        Args:
            exchange: Exchange name for synthesized repair publication.
        """
        if not self._pending_candle_repairs:
            return
        groups = list(self._due_candle_repair_groups().values())
        strategy_symbols = self._candle_repair_priority_symbols()
        priorities = (
            (groups,)
            if strategy_symbols is None
            else self._prioritize_candle_repair_groups(groups, strategy_symbols)
        )
        await self._run_candle_repair_groups(priorities, exchange, _CANDLE_REPAIR_MAX_CONCURRENCY)

    def _abandon_remaining_candle_repairs(self) -> None:
        """Log and clear repair state that cannot be completed on shutdown."""
        repair_count = len(self._pending_candle_repairs)
        late_count = len(self._pending_late_candle_drops)
        if repair_count == 0 and late_count == 0:
            return
        logger.warning(
            f"abandoned pending candle repairs during shutdown: repairs={repair_count} "
            f"late_drops={late_count}; committed 1m plane remains the source of truth "
            "and higher-timeframe rows resync on the next correction or manual backfill"
        )
        self._pending_candle_repairs.clear()
        self._unprotected_candle_repairs.clear()
        self._pending_late_candle_drops.clear()
        self._repair_drop_key_by_repair_key.clear()
        self._committed_candle_write_sequences.clear()
        self._candle_write_sequence_references.clear()
        self._candle_repair_keys_by_sequence.clear()
        self._candle_repair_output_keys.clear()
        self._pending_candle_repairs_by_symbol.clear()
        self._waiting_candle_repairs_by_symbol.clear()
        self._catchup_clean_windows.clear()
        self._catchup_clean_timeframes.clear()
        self._candle_write_sequence_by_row_id.clear()
        self._invalidate_candle_repair_plan()

    def _due_candle_repair_groups(
        self,
    ) -> dict[tuple[str, datetime], _CandleRepairGroup]:
        """Collect repair keys whose writer sequence and frontier are ready.

        Returns:
            Pending repair entries grouped by native symbol and window start.
        """
        self._candle_repair_backlog = False
        self._next_candle_repair_at = math.inf
        self._repair_round_next_ready_at = math.inf
        aggregator = self._candle_aggregator
        if aggregator is None:
            return {}
        groups: dict[tuple[str, datetime], _CandleRepairGroup] = {}
        now = monotonic()
        settled_cutoff = datetime.now(UTC) - timedelta(seconds=self._candle_flush_grace_seconds())
        for key, pending in self._pending_candle_repairs.items():
            retry_at = max(pending.retry_at, pending.recovery_retry_at)
            if retry_at > now:
                self._next_candle_repair_at = min(self._next_candle_repair_at, retry_at)
                if pending.last_repair_round != self._candle_repair_round:
                    self._repair_round_next_ready_at = min(
                        self._repair_round_next_ready_at, retry_at
                    )
                continue
            if pending.output_sequence is not None:
                continue
            if (
                pending.required_sequence is not None
                and pending.required_sequence not in self._committed_candle_write_sequences
            ):
                continue
            if not self._candle_repair_window_ready(
                key, pending, aggregator, settled_cutoff=settled_cutoff
            ):
                if key in self._voided_candle_windows:
                    self._next_candle_repair_at = min(
                        self._next_candle_repair_at, now + _RECOVERED_CANDLE_RETRY_S
                    )
                continue
            group_key = (key.symbol, key.window_begin)
            groups.setdefault(group_key, []).append(
                (key, pending.required_sequence, pending.expected_source_minutes)
            )
        return groups

    def _candle_repair_window_ready(
        self,
        key: _CandleRepairKey,
        pending: _PendingCandleRepair,
        aggregator: CandleAggregator,
        *,
        settled_cutoff: datetime | None = None,
    ) -> bool:
        """Keep live frontiers intact while permitting fully proved settled history.

        Args:
            key: Canonical synthesized window identity.
            pending: Repair policy and exact source-minute dependencies.
            aggregator: Live aggregator whose frontier owns ordinary repairs.
            settled_cutoff: Precomputed UTC cutoff (now minus flush grace), or
                ``None`` to compute it on demand.

        Returns:
            Whether the normal frontier or a settled full historical grid permits work.
        """
        if not pending.historical_only:
            return aggregator.has_closed_window(key.symbol, key.timeframe, key.window_begin)
        if (
            pending.historical_grid_ready is None
            or pending.historical_checked_minutes is not pending.expected_source_minutes
        ):
            width = aggregator.timeframe_seconds(key.timeframe)
            if key.window_begin != CandleAggregator._floor(key.window_begin, width):
                pending.historical_grid_ready = False
            else:
                minutes = _window_minutes(key.window_begin, width)
                pending.historical_grid_ready = pending.expected_source_minutes == minutes
                pending.historical_window_end = key.window_begin + timedelta(seconds=width)
            pending.historical_checked_minutes = pending.expected_source_minutes
        if not pending.historical_grid_ready or pending.historical_window_end is None:
            return False
        cutoff = (
            datetime.now(UTC) - timedelta(seconds=self._candle_flush_grace_seconds())
            if settled_cutoff is None
            else settled_cutoff
        )
        return pending.historical_window_end <= cutoff

    async def _repair_candle_group(
        self,
        entries: _CandleRepairGroup,
        exchange: MarketDataExchange,
        semaphore: asyncio.Semaphore,
    ) -> list[_CandleRepairResult]:
        """Repair a group of keys under the shared concurrency cap.

        A key that was dropped, or whose source dependency changed, while the
        group waited for its slot is skipped: the new write may not be committed
        yet, and its commit wakes the loop again.

        Args:
            entries: Pending repair keys, required sequences, and count gates.
            exchange: Exchange name for synthesized repair publication.
            semaphore: Shared concurrency limiter.

        Returns:
            Repair results for each entry.
        """
        async with semaphore:
            results: list[_CandleRepairResult] = []
            for key, required_sequence, expected_source_minutes in entries:
                queued = self._pending_candle_repairs.get(key)
                if queued is None or queued.required_sequence != required_sequence:
                    continue
                source_version = queued.source_version
                slow_retry_fired = (
                    queued.waiting_for_source and monotonic() >= queued.recovery_retry_at
                )
                outcome = await self._repair_candle_key(key, exchange, expected_source_minutes)
                pending = self._pending_candle_repairs.get(key)
                output_sequence = None if pending is None else pending.output_sequence
                results.append(
                    _CandleRepairResult(
                        key,
                        required_sequence,
                        outcome is True,
                        output_sequence,
                        expected_source_minutes,
                        lock_sqlstate=outcome if isinstance(outcome, str) else None,
                        missing_sources=outcome is _REPAIR_MISSING_SOURCES,
                        source_version=source_version,
                        slow_retry_fired=slow_retry_fired,
                    )
                )
            return results

    async def _repair_candle_key(
        self,
        key: _CandleRepairKey,
        exchange: MarketDataExchange,
        expected_source_minutes: frozenset[datetime] | None = None,
    ) -> bool | str | _RepairMissingSources:
        """Re-derive and publish one synthesized candle from persisted 1m rows.

        Args:
            key: Synthesized candle natural key to repair.
            exchange: Exchange name for synthesized repair publication.
            expected_source_minutes: Source-set gate for seeded-incomplete repairs, or
                ``None`` for exact late-correction repairs.

        Returns:
            True when output was queued for exact acknowledgement or committed historically,
            ``_REPAIR_MISSING_SOURCES`` when a clean database read found missing 1m inputs,
            False for other failures, or the SQLSTATE when PostgreSQL rolled back due to
            lock contention.
        """
        try:
            pending = self._pending_candle_repairs.get(key)
            required_sequence = None if pending is None else pending.required_sequence
            candle, sources = await self._derive_repair_with_sources(key, expected_source_minutes)
            if candle is None:
                if self.repository is not None and self._candle_aggregator is not None:
                    return _REPAIR_MISSING_SOURCES
                return False
            if self._completion_follows_consumer():
                candle = replace(candle, acquired_at=datetime.now(UTC))
            if pending is not None and pending.historical_only:
                return await self._commit_historical_candle_repair(
                    candle, exchange, key.timeframe, sources
                ) and await self._announce_recovered_candle(
                    key, pending, required_sequence, exchange
                )
            output_sequence = await self._publish_synthesized_candle(
                candle, exchange, key.timeframe
            )
            if output_sequence is None:
                return False
            if (
                pending is not None
                and self._pending_candle_repairs.get(key) is pending
                and pending.required_sequence == required_sequence
                and pending.expected_source_minutes == expected_source_minutes
            ):
                pending.output_sequence = output_sequence
                self._candle_repair_output_keys[output_sequence] = key
            return True
        except Exception as e:
            return self._classify_candle_repair_failure(key, e)

    @staticmethod
    def _classify_candle_repair_failure(key: _CandleRepairKey, exc: Exception) -> bool | str:
        """Distinguish rolled-back lock failures from ordinary repair failures.

        Args:
            key: Synthesized candle whose repair raised.
            exc: Exception raised during derivation or persistence.

        Returns:
            A transient SQLSTATE or False after logging an ordinary failure.
        """
        sqlstate = _database_sqlstate(exc)
        if sqlstate is not None and sqlstate in _CANDLE_LOCK_SQLSTATES:
            return sqlstate
        logger.error(
            f"candle repair failed: symbol={key.symbol} timeframe={key.timeframe} "
            f"window={key.window_begin.isoformat()} error={exc}"
        )
        return False

    async def _commit_historical_candle_repair(
        self,
        candle: CandleUpdate,
        exchange: MarketDataExchange,
        timeframe: str,
        sources: frozenset[RepairSourceVersion],
    ) -> bool:
        """Commit historical repairs under source ownership without market events.

        The commit also proves, under the writer fence, that the 1m versions the
        candle was derived from are still current. If a minute changed after
        the read, nothing is written and nothing is announced; the repair stays
        pending and its next attempt derives from the new grid.

        Args:
            candle: Complete synthesized repair derived from committed inputs.
            exchange: Canonical exchange owning the durable candle.
            timeframe: Canonical higher timeframe being repaired.
            sources: The 1m versions the candle was derived from.

        Returns:
            True after acknowledged guarded commit, False when identity or policy
            refuses or a source minute changed.

        Raises:
            Exception: Propagates uncertain or failed transaction outcomes.
        """
        if not self._should_persist_row("candles", exchange, candle.symbol):
            return False
        instrument = await self._ensure_instrument(candle.symbol)
        if instrument is None:
            return False
        repair_key = _CandleRepairKey(candle.symbol, timeframe, candle.interval_begin)
        vwap_unknown, trades_unknown = self._derived_repair_unknown_stats.pop(
            repair_key, (False, False)
        )
        row: CandleUpsertRow = {
            "instrument_public_id": instrument,
            "timeframe": timeframe,
            "open_at": candle.interval_begin,
            "timestamp": datetime.now(UTC) if candle.acquired_at is None else candle.acquired_at,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("candles.historical_repair"),
            "open": candle.open,
            "high": candle.high,
            "low": candle.low,
            "close": candle.close,
            "vwap": None if vwap_unknown else candle.vwap,
            "volume": candle.volume,
            "trades": None if trades_unknown else candle.trades,
            "complete": True,
            "source": "synthesized",
            "price_basis": self._candle_price_basis_for(timeframe),
        }
        committed = await self._persist_historical_candle_rows([row], sources=sources)
        if not committed:
            logger.info(
                f"candle repair rederives after a source minute changed: symbol={candle.symbol} "
                f"timeframe={timeframe} window={candle.interval_begin.isoformat()}"
            )
        return committed

    async def _announce_recovered_candle(
        self,
        key: _CandleRepairKey,
        pending: _PendingCandleRepair,
        required_sequence: int | None,
        exchange: MarketDataExchange,
    ) -> bool:
        """Publish a repaired window once if the live path lost it to a feed break.

        Every other historical repair stays silent on the bus. The frame carries
        the stored row and its identity, because the guarded write may have kept
        an existing row instead of the repair's candidate. A repair superseded by
        a corrected source minute leaves the announcement to its successor.

        Args:
            key: Repaired candle window whose row is committed.
            pending: Repair generation that produced the row.
            required_sequence: Source write the repair depended on when it read
                the minutes; a newer dependency supersedes this result.
            exchange: Exchange name for message provenance.

        Returns:
            False when the announcement is still owed and must be retried.
        """
        if not self._voided_candle_window_is_current(key):
            return True
        rows = await self._require_repository().get_candles(
            key.symbol,
            key.timeframe,
            key.window_begin,
            key.window_begin,
            self._get_exchange_name(),
            datetime.now(UTC),
            complete=True,
        )
        superseded = (
            self._pending_candle_repairs.get(key) is not pending
            or pending.required_sequence != required_sequence
        )
        if superseded or not self._voided_candle_window_is_current(key):
            return True
        if not rows:
            return False
        candle = self._candle_update_from_row(rows[0], key.symbol)
        topic, message = self._synthesized_candle_message(
            candle, exchange, key.timeframe, rows[0]["public_id"]
        )
        message.vwap = rows[0]["vwap"]
        message.trades = rows[0]["trades"]
        if await self._publish_message(topic, message) is None:
            return False
        self._voided_candle_windows.discard(key)
        logger.info(
            f"published candle recovered after a feed break: symbol={key.symbol} "
            f"timeframe={key.timeframe} window={key.window_begin.isoformat()}"
        )
        return True

    async def _persist_historical_candle_rows(
        self, rows: list[CandleUpsertRow], *, sources: frozenset[RepairSourceVersion] | None = None
    ) -> bool:
        """Commit quiet historical rows through the publisher's owned boundary.

        Args:
            rows: Complete synthesized rows without live event sequence numbers.
            sources: For one repaired row, the 1m versions it was derived from,
                which the commit rechecks under the writer fence.

        Returns:
            False only when a repaired row's sources changed and nothing was written.
        """
        return await _commit_historical_rows(self._require_repository(), rows, sources)

    async def _derive_repaired_synthesized_candle(
        self, key: _CandleRepairKey, expected_source_minutes: frozenset[datetime] | None = None
    ) -> CandleUpdate | None:
        """Read persisted 1m rows and rebuild one higher-timeframe candle.

        Args:
            key: Synthesized candle natural key to repair.
            expected_source_minutes: Distinct complete 1m source minutes that
                must be present for a seeded-incomplete repair, or ``None`` for
                exact repairs.

        Returns:
            Re-derived synthesized candle, or ``None`` when fail-safe guards
            suppress the repair.
        """
        candle, _sources = await self._derive_repair_with_sources(key, expected_source_minutes)
        return candle

    async def _derive_repair_with_sources(
        self, key: _CandleRepairKey, expected_source_minutes: frozenset[datetime] | None
    ) -> tuple[CandleUpdate | None, frozenset[RepairSourceVersion]]:
        """Rebuild one higher-timeframe candle and return the 1m versions it was built from.

        A guarded commit compares those versions with the current ones under
        its writer fence, see :meth:`_commit_historical_candle_repair`.

        Args:
            key: Synthesized candle natural key to repair.
            expected_source_minutes: See :meth:`_derive_repaired_synthesized_candle`.

        Returns:
            The candle or ``None``, and the source versions that were read.
        """
        self._derived_repair_unknown_stats.pop(key, None)
        repository = self.repository
        aggregator = self._candle_aggregator
        if repository is None or aggregator is None:
            return None, frozenset()
        tf_seconds = aggregator.timeframe_seconds(key.timeframe)
        window_end = key.window_begin + timedelta(seconds=tf_seconds)
        rows = await repository.get_candles(
            key.symbol,
            "1m",
            key.window_begin,
            window_end - timedelta(microseconds=1),
            self._get_exchange_name(),
            datetime.now(UTC),
            order="asc",
        )
        sources = repair_source_versions(rows)
        pending = self._pending_candle_repairs.get(key)
        observed_source_minutes = {row["open_at"] for row in rows if row["complete"]}
        if pending is not None and expected_source_minutes is not None:
            pending.last_observed_minute_count = len(observed_source_minutes)
        if not rows or any(not row["complete"] for row in rows):
            return None, sources
        if not self._candle_repair_source_ready(
            key, rows, observed_source_minutes, expected_source_minutes
        ):
            return None, sources
        repair_aggregator = CandleAggregator(
            [key.timeframe],
            live_epoch=key.window_begin,
            forward_fill=True,
        )
        for row in rows:
            repair_aggregator.fold(self._candle_update_from_row(row, key.symbol))
        for timeframe, candle in repair_aggregator.flush(window_end):
            if timeframe == key.timeframe and candle.interval_begin == key.window_begin:
                self._record_derived_repair_unknown_stats(key, rows)
                return candle, sources
        return None, sources

    def _record_derived_repair_unknown_stats(
        self, key: _CandleRepairKey, rows: list[CandleRow]
    ) -> None:
        """Preserve unknown VWAP or trade count when any constituent minute omits them."""
        vwap_unknown = any(row["vwap"] is None and row["volume"] > 0 for row in rows)
        trades_unknown = any(row["trades"] is None for row in rows)
        if vwap_unknown or trades_unknown:
            self._derived_repair_unknown_stats[key] = (vwap_unknown, trades_unknown)
        else:
            self._derived_repair_unknown_stats.pop(key, None)

    def _allow_unknown_catchup_statistics(self) -> bool:
        """Whether repaired 1m history for this venue may carry unknown VWAP or trades."""
        return False

    def _candle_repair_source_ready(
        self,
        key: _CandleRepairKey,
        rows: list[CandleRow],
        observed: set[datetime],
        expected: frozenset[datetime] | None,
    ) -> bool:
        """Require exact full history inputs while preserving normal repair semantics.

        In full-grid mode an ordinary repair, a seeded-incomplete one as much
        as a late correction, also needs every minute of its window.

        Args:
            key: Repair whose pending policy selects exact historical evidence.
            rows: Complete committed source versions from the actual read.
            observed: Distinct complete minute boundaries in that read.
            expected: Declared source-minute dependency set.

        Returns:
            Whether exact historical or existing normal source requirements hold.
        """
        pending = self._pending_candle_repairs.get(key)
        allow_unknown = self._allow_unknown_catchup_statistics()
        if pending is not None and pending.historical_only:
            return (
                expected is not None
                and len(rows) == len(expected)
                and observed == expected
                and all(
                    is_complete_historical_minute(
                        row, datetime.now(UTC), allow_unknown_statistics=allow_unknown
                    )
                    for row in rows
                )
            )
        if self._candle_repair_requires_full_grid():
            return observed == _window_minutes(key.window_begin, window_seconds(key.timeframe))
        return expected is None or observed.issuperset(expected)

    def _candle_repair_requires_full_grid(self) -> bool:
        """Return whether a repair must see every minute of its window, as the live path does.

        Where the live aggregator closes a bar complete only on a full minute
        grid, a repair from the durable plane must hold the same line, or it
        would publish the very bar the live path withheld.

        Returns:
            Whether the live aggregator is in active full-grid mode.
        """
        aggregator = self._candle_aggregator
        return isinstance(aggregator, CandleAggregator) and aggregator.requires_full_grid()

    async def _reconcile_catchup_repairs(
        self, symbol: str, start: datetime, end: datetime, changed: frozenset[datetime]
    ) -> None:
        """Schedule historical-only repairs once full minute grids commit.

        Repeated unchanged passes skip storage reads and Python higher-timeframe
        re-aggregation for verified clean higher-timeframe windows until a 1m
        commit affects them or their slow-verification TTL expires.

        Args:
            symbol: Canonical symbol whose bounded catchup pass finished.
            start: Inclusive UTC start of the reconciled window.
            end: Exclusive horizon of closed minutes considered.
            changed: Minutes inserted or corrected by catchup whose commits were
                acknowledged.
        """
        if self._candle_aggregator is None:
            return
        timeframes = [tf for tf in self.settings.timeframes if tf in SUPPORTED_SYNTHESIS_TIMEFRAMES]
        if not timeframes:
            return
        skip_windows: set[tuple[str, datetime]]
        if changed:
            self._note_committed_1m_candles(symbol, changed)
            check_start, check_end, target_timeframes, skip_windows = (
                start,
                end,
                timeframes,
                set(),
            )
        else:
            check_start, check_end, target_timeframes, skip_windows = (
                self._uncovered_catchup_windows(symbol, start, end, timeframes)
            )
        if not target_timeframes:
            return
        source_version = self._candle_source_version_by_symbol.get(symbol, 0)
        rows = await self._require_repository().get_candles(
            symbol,
            "1m",
            repair_read_start(check_start, target_timeframes),
            check_end - timedelta(microseconds=1),
            self._get_exchange_name(),
            datetime.now(UTC),
            limit=_CATCHUP_REPAIR_SOURCE_ROW_LIMIT,
            order="asc",
        )
        windows = [
            window
            for window in complete_repair_windows(
                rows,
                check_start,
                check_end,
                target_timeframes,
                allow_unknown_statistics=self._allow_unknown_catchup_statistics(),
            )
            if (window.timeframe, window.begin) not in skip_windows
        ]
        revised_windows = [window for window in windows if not window.minutes.isdisjoint(changed)]
        unchanged_windows = [window for window in windows if window.minutes.isdisjoint(changed)]
        for window in revised_windows:
            self._schedule_seeded_incomplete_candle_repair_key(
                _CandleRepairKey(symbol, window.timeframe, window.begin),
                window.minutes,
                historical_only=True,
                revised=True,
            )
        existing = await self._existing_higher_tf_windows(symbol, unchanged_windows, rows)
        for window in unchanged_windows:
            if (window.timeframe, window.begin) in existing:
                continue
            key = _CandleRepairKey(symbol, window.timeframe, window.begin)
            self._schedule_seeded_incomplete_candle_repair_key(
                key,
                window.minutes,
                historical_only=True,
                revised=False,
            )
            if self._resume_parked_candle_repair(key):
                self._candle_repair_event.set()
        if (
            len(rows) < _CATCHUP_REPAIR_SOURCE_ROW_LIMIT
            and self._candle_source_version_by_symbol.get(symbol, 0) == source_version
        ):
            self._record_catchup_clean_windows(symbol, existing)

    def _prune_expired_clean_windows(
        self, symbol: str, now_mono: float
    ) -> dict[tuple[str, datetime], float] | None:
        """Evict expired clean-window entries for ``symbol`` and return remaining ones."""
        cached = self._catchup_clean_windows.get(symbol)
        if cached is None:
            return None
        expired = [win_key for win_key, expires_at in cached.items() if expires_at <= now_mono]
        for win_key in expired:
            del cached[win_key]
        if not cached:
            del self._catchup_clean_windows[symbol]
            self._catchup_clean_timeframes.pop(symbol, None)
            return None
        return cached

    def _uncovered_catchup_windows(
        self, symbol: str, start: datetime, end: datetime, timeframes: list[str]
    ) -> tuple[datetime, datetime, list[str], set[tuple[str, datetime]]]:
        """Narrow an unchanged catchup pass to unverified or expired closed windows."""
        now_mono = monotonic()
        cached = self._prune_expired_clean_windows(symbol, now_mono)
        min_start = end
        max_end = start
        active: list[str] = []
        skip_windows: set[tuple[str, datetime]] = set()
        for timeframe in timeframes:
            width = window_seconds(timeframe)
            step = timedelta(seconds=width)
            begin = CandleAggregator._floor(start, width)
            end_closed = CandleAggregator._floor(end, width)
            tf_has_uncovered = False
            while begin < end_closed:
                win_key = (timeframe, begin)
                repair_key = _CandleRepairKey(symbol, timeframe, begin)
                expires_at = None if cached is None else cached.get(win_key)
                is_clean = (
                    expires_at is not None
                    and repair_key not in self._pending_candle_repairs
                    and repair_key not in self._voided_candle_windows
                )
                if is_clean:
                    skip_windows.add(win_key)
                else:
                    tf_has_uncovered = True
                    min_start = min(min_start, begin)
                    max_end = max(max_end, begin + step)
                begin += step
            if tf_has_uncovered:
                active.append(timeframe)
        return min_start, max_end, active, skip_windows

    def _record_catchup_clean_windows(
        self, symbol: str, verified_windows: set[tuple[str, datetime]]
    ) -> None:
        """Prune expired clean-window entries for ``symbol`` and record newly verified ones."""
        now_mono = monotonic()
        symbol_clean = self._prune_expired_clean_windows(symbol, now_mono)
        if not verified_windows:
            return
        if symbol_clean is None:
            symbol_clean = self._catchup_clean_windows.setdefault(symbol, {})
        tracked_timeframes = self._catchup_clean_timeframes.setdefault(symbol, set())
        expires_at = now_mono + _CATCHUP_CLEAN_WINDOW_TTL_S + self._symbol_clean_spread_s(symbol)
        for timeframe, window_begin in verified_windows:
            repair_key = _CandleRepairKey(symbol, timeframe, window_begin)
            if (
                repair_key in self._pending_candle_repairs
                or repair_key in self._voided_candle_windows
            ):
                continue
            symbol_clean[(timeframe, window_begin)] = expires_at
            tracked_timeframes.add(timeframe)

    async def _existing_higher_tf_windows(
        self,
        symbol: str,
        windows: list[CatchupRepairWindow],
        source_rows: list[CandleRow],
    ) -> set[tuple[str, datetime]]:
        """Read which unchanged higher-timeframe windows already match their 1m sources.

        Args:
            symbol: Canonical symbol whose higher-timeframe rows are checked.
            windows: Complete closed windows with no changed source minute.
            source_rows: Committed 1m rows already loaded for ``symbol``.

        Returns:
            ``(timeframe, open_at)`` pairs whose persisted higher-timeframe row is
            already complete and consistent with ``source_rows``.
        """
        if not windows:
            return set()
        by_timeframe: dict[str, dict[datetime, CatchupRepairWindow]] = {}
        for window in windows:
            by_timeframe.setdefault(window.timeframe, {})[window.begin] = window
        source_by_minute = {row["open_at"]: row for row in source_rows if row["complete"]}
        repository = self._require_repository()
        exchange = self._get_exchange_name()
        existing: set[tuple[str, datetime]] = set()
        for timeframe, window_by_begin in by_timeframe.items():
            persisted = await repository.get_candles(
                symbol,
                timeframe,
                min(window_by_begin),
                max(window_by_begin),
                exchange,
                None,
                complete=True,
                order="asc",
            )
            for row in persisted:
                matched = window_by_begin.get(row["open_at"])
                if (
                    matched is not None
                    and row["timeframe"] == timeframe
                    and row["complete"]
                    and self._persisted_higher_tf_matches_sources(
                        symbol, matched, row, source_by_minute
                    )
                ):
                    existing.add((timeframe, row["open_at"]))
        return existing

    def _persisted_higher_tf_matches_sources(
        self,
        symbol: str,
        window: CatchupRepairWindow,
        persisted: CandleRow,
        source_by_minute: dict[datetime, CandleRow],
    ) -> bool:
        """Compare a stored higher-TF row against the exact 1m grid including null provenance.

        Args:
            symbol: Canonical symbol owning the window.
            window: Complete closed higher-timeframe window being checked.
            persisted: Active complete higher-timeframe row read from storage.
            source_by_minute: Committed 1m rows indexed by ``open_at``.

        Returns:
            True when repairing the window would be a no-op against storage.
        """
        if persisted["source"] != "synthesized":
            return True
        window_end = window.begin + timedelta(seconds=window_seconds(window.timeframe))
        repair_aggregator = CandleAggregator(
            [window.timeframe], live_epoch=window.begin, forward_fill=True
        )
        constituents = [source_by_minute[minute] for minute in sorted(window.minutes)]
        for row in constituents:
            repair_aggregator.fold(self._candle_update_from_row(row, symbol))
        vwap_unknown = any(row["vwap"] is None and row["volume"] > 0 for row in constituents)
        trades_unknown = any(row["trades"] is None for row in constituents)
        persisted_values: tuple[object, ...] = (
            persisted["open"],
            persisted["high"],
            persisted["low"],
            persisted["close"],
            persisted["volume"],
            persisted["vwap"],
            persisted["trades"],
        )
        return any(
            timeframe == window.timeframe
            and candidate.interval_begin == window.begin
            and persisted_values
            == (
                candidate.open,
                candidate.high,
                candidate.low,
                candidate.close,
                candidate.volume,
                None if vwap_unknown else candidate.vwap,
                None if trades_unknown else candidate.trades,
            )
            for timeframe, candidate in repair_aggregator.flush(window_end)
        )

    async def _candle_writer_loop(self) -> None:
        """Drain :attr:`_candle_write_queue` and flush candles to the database.

        Mirror of :meth:`_tick_writer_loop` — see that docstring for the
        drain / ``task_done`` / ``timeout <= 0`` invariants. Candle
        volume is ~10-50× lower than ticks (one row per
        ``timeframe`` window per instrument), so the queue cap is
        ``_CANDLE_WRITE_QUEUE_MAX``.

        That ratio no longer holds on a venue running minute completion. There
        the 1m plane goes from sparse to one row per subscribed instrument per
        minute, arriving as a single burst within a second or two of each
        boundary — on Kraken spot roughly 1500 rows at once against a 20 000-row
        cap. The cap absorbs it, but the exposure changes shape: a writer stall
        now makes the drop-oldest eviction discard REAL bars faster.
        """
        state = _WriterBatchState[CandleUpsertRow]([])
        self._candle_writer_backoff_s = _WRITER_RECONNECT_INITIAL_BACKOFF_S
        while True:
            try:
                async with self._open_candle_writer_session() as writer_session:
                    self._candle_writer_session = writer_session
                    try:
                        await self._drain_writer_session(
                            self._candle_write_queue,
                            state,
                            self._candle_batch_max_rows,
                            _CANDLE_WRITER_SHUTDOWN_POLL_S,
                            self._flush_candle_writer_batch,
                        )
                    finally:
                        self._candle_writer_session = None
                return
            except _WriterSessionLostError as exc:
                if self._writer_recovery_finished(self._candle_write_queue, state):
                    return
                self._candle_writer_backoff_s = await self._writer_recovery_backoff(
                    "candle", self._candle_writer_backoff_s, len(state.batch), exc
                )

    @contextlib.asynccontextmanager
    async def _open_candle_writer_session(self) -> AsyncIterator[AsyncSession | None]:
        """Open the candle writer task's long-lived database session.

        Mirror of :meth:`_open_tick_writer_session`. When the
        publisher has a real repository attached, yields a single
        ``AsyncSession`` reused across every candle flush so the
        per-flush connection-acquire cost amortises over the writer
        task's lifetime.

        Yields:
            ``AsyncSession`` bound to the repository's writer
            connection, or ``None`` when no repository is available.
        """
        if self.repository is None:
            yield None
            return
        async with self.repository.session() as session:
            yield session

    async def _flush_candle_writer_batch(self, batch: list[CandleUpsertRow]) -> None:
        """Flush the candle writer batch and balance the queue ``task_done`` debt.

        Mirror of :meth:`_flush_tick_writer_batch`. Captures
        ``flushed_count`` before awaiting the flush so a future
        mutation of ``batch`` during ``_flush_candle_batch`` cannot
        desync the ``task_done`` count.

        On the :class:`_WriterSessionLostError` path the row-by-row
        fallback may have already trimmed committed rows off ``batch``;
        we acknowledge the trimmed prefix (``flushed_count -
        len(batch)``) with ``task_done`` so ``queue.join`` stays
        accurate, then re-raise so the writer loop can dispose the
        dead session and re-open.

        Args:
            batch: In-flight write batch. Cleared in place on a
                fully-successful flush; left at "retry-pending" length
                when a disconnect mid-flush triggers re-acquisition.
        """
        if not batch:
            return
        flushed_count = len(batch)
        try:
            await self._flush_candle_batch(batch)
        except _WriterSessionLostError:
            committed_prefix = flushed_count - len(batch)
            for _ in range(committed_prefix):
                self._candle_write_queue.task_done()
            raise
        for _ in range(flushed_count):
            self._candle_write_queue.task_done()
        batch.clear()

    async def _process_candle(
        self,
        candle: CandleUpdate,
        exchange: MarketDataExchange,
        timeframe: str,
    ) -> CandleUpsertRow | None:
        """Build candle message, publish to ZMQ, and return a DB row.

        Publish-after-row: the row is computed first so that an
        instrument-resolution failure cannot waste a ZMQ publish on
        a candle that won't be persisted. Returns ``None`` when
        instrument resolution fails (unknown symbol) — ZMQ is then
        skipped too because no callers (frontend / strategy / backtest)
        can correlate an unknown-instrument candle to a Snapper
        Symbol downstream.

        Args:
            candle: Raw candle update from exchange client.
            exchange: Exchange name for message provenance.
            timeframe: Candle timeframe interval.

        Returns:
            ``CandleUpsertRow`` ready for the writer queue, or
            ``None`` when the instrument could not be resolved.
        """
        self._mark_candle_liveness_progress()
        native_symbol = candle.symbol
        instrument_public_id = await self._ensure_instrument(native_symbol)
        if instrument_public_id is None:
            return None
        public_id = await self._resolve_live_candle_public_id(
            instrument_public_id, timeframe, candle.interval_begin, native_symbol
        )
        topic = self._build_data_topic(
            native_symbol, MarketDataTypeEnum.CANDLES, timeframe=timeframe
        )
        received_at = datetime.now(UTC)
        window_closed = received_at >= candle.interval_begin + timedelta(
            seconds=window_seconds(timeframe)
        )
        frame_origin, frame_window_start, frame_window_end = self._get_frame_provenance()
        candle_msg = CandleData(
            public_id=public_id,
            timestamp=received_at if candle.acquired_at is None else candle.acquired_at,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            exchange=exchange,
            instrument=native_symbol,
            volume=candle.volume,
            timeframe=timeframe,
            open_at=candle.interval_begin,
            open=candle.open,
            high=candle.high,
            low=candle.low,
            close=candle.close,
            vwap=candle.vwap,
            trades=candle.trades,
            complete=window_closed,
            origin=frame_origin,
            replay_window_start=frame_window_start,
            replay_window_end=frame_window_end,
        )
        row = self._build_candle_row(
            candle_msg,
            instrument_public_id,
            source=self._candle_source_for(timeframe),
            complete=candle_msg.complete,
            price_basis=self._candle_price_basis_for(timeframe),
        )
        await self._publish_message(topic, candle_msg)
        self._last_data_timestamps[native_symbol] = received_at.timestamp() * 1000
        return row

    def _mark_candle_liveness_progress(self) -> None:
        """Record live candle progress for feed recovery checks.

        Returns:
            None.
        """
        now = monotonic()
        self._last_message_at = now
        self._last_candle_msg_at = now

    async def _publish_synthesized_candle(
        self, candle: CandleUpdate, exchange: MarketDataExchange, timeframe: str
    ) -> int | None:
        """Publish AND persist a synthesized higher-timeframe candle (Phase 3).

        The persisting twin of :meth:`_process_candle` for bars the
        :class:`CandleAggregator` rolls up from the 1m stream. Resolves the
        instrument, reuses the stable candle ``public_id`` (so re-emissions are
        idempotent), publishes to ZMQ, and — gated by the SAME persist policy as
        the native 1m path (:meth:`_should_persist_row`) — enqueues a durable
        row tagged ``source='synthesized'`` carrying the aggregator's
        trustworthy-boundary ``complete`` flag. A re-emitted ``(instrument,
        timeframe, open_at)`` is an SCD2 no-op unless OHLCV or provenance
        changed (e.g. a completeness flip). Publish is unconditional; only the
        DB write is policy-gated, mirroring the native path.

        Args:
            candle: Synthesized higher-timeframe candle from the aggregator.
            exchange: Exchange name for message provenance.
            timeframe: Explicit timeframe label from the aggregator (never
                decoded from ``candle.interval``).

        Returns:
            Exact queued writer sequence, or ``None`` when no durable row was queued.
        """
        native_symbol = candle.symbol
        instrument_public_id = await self._ensure_instrument(native_symbol)
        if instrument_public_id is None:
            return None
        public_id = await self._resolve_live_candle_public_id(
            instrument_public_id, timeframe, candle.interval_begin, native_symbol
        )
        topic, candle_msg = self._synthesized_candle_message(candle, exchange, timeframe, public_id)
        repair_key = _CandleRepairKey(native_symbol, timeframe, candle.interval_begin)
        vwap_unknown, trades_unknown = self._derived_repair_unknown_stats.pop(
            repair_key, (False, False)
        )
        if vwap_unknown:
            candle_msg.vwap = None
        if trades_unknown:
            candle_msg.trades = None
        row = self._build_candle_row(
            candle_msg,
            instrument_public_id,
            source="synthesized",
            complete=candle.complete,
            price_basis=self._candle_price_basis_for(timeframe),
        )
        if vwap_unknown:
            row["vwap"] = None
        if trades_unknown:
            row["trades"] = None
        if await self._publish_message(topic, candle_msg) is not None:
            self._voided_candle_windows.discard(
                _CandleRepairKey(native_symbol, timeframe, candle.interval_begin)
            )
        if self._should_persist_row("candles", exchange, native_symbol):
            sequence = self._assign_candle_write_sequence(row)
            evicted = _enqueue_or_drop_oldest_candle_write(
                self._candle_write_queue, row, self._get_exchange_name()
            )
            if evicted is not None:
                self._evict_candle_write(evicted)
            return sequence
        return None

    def _synthesized_candle_message(
        self, candle: CandleUpdate, exchange: MarketDataExchange, timeframe: str, public_id: str
    ) -> tuple[str, CandleData]:
        """Build the bus frame of one synthesized candle, taking its next topic sequence.

        Args:
            candle: Synthesized candle to announce.
            exchange: Exchange name for message provenance.
            timeframe: Explicit timeframe label of the candle.
            public_id: Identity shared with the candle's durable row.

        Returns:
            The topic and the frame to send on it.
        """
        topic = self._build_data_topic(
            candle.symbol, MarketDataTypeEnum.CANDLES, timeframe=timeframe
        )
        frame_origin, frame_window_start, frame_window_end = self._get_frame_provenance()
        message = CandleData(
            public_id=public_id,
            timestamp=datetime.now(UTC) if candle.acquired_at is None else candle.acquired_at,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            exchange=exchange,
            instrument=candle.symbol,
            volume=candle.volume,
            timeframe=timeframe,
            open_at=candle.interval_begin,
            open=candle.open,
            high=candle.high,
            low=candle.low,
            close=candle.close,
            vwap=candle.vwap,
            trades=candle.trades,
            complete=candle.complete,
            origin=frame_origin,
            replay_window_start=frame_window_start,
            replay_window_end=frame_window_end,
        )
        return topic, message

    async def _complete_deferred_candle_seed(
        self, aggregator: DeferredCandleAggregator, symbols: list[str], as_of: datetime
    ) -> None:
        """Restore higher windows while the minute consumer and writer keep running.

        Args:
            aggregator: The live aggregator holding synthesis operations during startup.
            symbols: The original subscription symbols, possibly a wildcard.
            as_of: The startup instant used for both the cut minute and the database snapshot.
        """
        started = monotonic()
        try:
            async with asyncio.timeout(_CANDLE_SEED_TIMEOUT_S):
                symbols_seeded, rows_read = await self._read_deferred_candle_seed(
                    aggregator, symbols, as_of
                )
                aggregator.protect_seed_windows_through(datetime.now(UTC))
                await self._replay_deferred_candle_seed(aggregator)
        except Exception as exc:
            resumed_at = self._feed_break_resume_at()
            aggregator.protect_seed_windows_through(resumed_at)
            voided = aggregator.abort_seed_replay(resumed_at)
            self._recover_voided_candle_windows([_CandleRepairKey(*key) for key in voided])
            logger.warning(
                "{}: higher candle seed abandoned after {:.2f}s: {}",
                self._get_exchange_name(),
                monotonic() - started,
                type(exc).__name__,
            )
            return
        finally:
            self._clear_deferred_seed_minute_writes()
        logger.info(
            "{}: higher candle seed finished with {} symbols and {} rows in {:.2f}s",
            self._get_exchange_name(),
            symbols_seeded,
            rows_read,
            monotonic() - started,
        )

    async def _replay_deferred_candle_seed(self, aggregator: DeferredCandleAggregator) -> None:
        """Publish the completed startup windows in the same order as their live inputs.

        Args:
            aggregator: The seeded aggregator with an ordered queue of synthesis operations.

        Raises:
            RuntimeError: Startup inputs were lost before the handoff could complete.
        """
        exchange = self._get_data_exchange()
        replayed = 0
        while not aggregator.finish_seed_replay():
            effects = aggregator.replay_next_seed_operation()
            if effects is None:
                raise RuntimeError("higher candle seed input buffer lost continuity")
            candles, voided = effects
            self._recover_voided_candle_windows([_CandleRepairKey(*key) for key in voided])
            self._drain_aggregator_repair_signals()
            for index, (timeframe, candle) in enumerate(candles):
                if aggregator.seed_replay_invalidated:
                    self._recover_voided_candle_windows(
                        [
                            _CandleRepairKey(pending.symbol, pending_tf, pending.interval_begin)
                            for pending_tf, pending in candles[index:]
                        ]
                    )
                    raise RuntimeError("higher candle seed input buffer lost continuity")
                await self._publish_synthesized_candle(candle, exchange, timeframe)
            replayed += 1
            if replayed % 256 == 0:
                await asyncio.sleep(0)

    async def _read_deferred_candle_seed(
        self, aggregator: DeferredCandleAggregator, symbols: list[str], as_of: datetime
    ) -> tuple[int, int]:
        """Read the common history range once and seed the proven prefixes per symbol.

        Args:
            aggregator: The aggregator receiving only persisted minutes before the cut.
            symbols: The original subscription symbols, possibly a wildcard.
            as_of: The fixed startup snapshot time.

        Returns:
            The number of symbols read and the number of persisted minute rows read.

        Raises:
            RuntimeError: The higher-timeframe buffer exceeded its startup limit.
        """
        repository = self.repository
        if repository is None:
            return 0, 0
        exchange = self._get_exchange_name()
        cutoff = CandleAggregator._floor(as_of, 60)
        last_open = cutoff - timedelta(minutes=1)
        starts = {
            timeframe: start
            for timeframe in aggregator.timeframes
            if (start := self._seed_read_start(aggregator, timeframe, cutoff, last_open))
            is not None
        }
        if not starts:
            return 0, 0
        seed_symbols = await self._resolve_seed_symbols(repository, symbols, exchange, as_of)
        symbols_read = rows_read = 0
        rows_by_symbol = repository.iter_candle_seed_rows(
            seed_symbols, exchange, min(starts.values()), cutoff, as_of
        )
        async with aclosing(rows_by_symbol) as reader:
            async for symbol, rows in reader:
                if aggregator.seed_replay_invalidated:
                    raise RuntimeError("higher candle seed input buffer lost continuity")
                self._seed_proven_candle_prefixes(aggregator, symbol, rows, starts, last_open)
                symbols_read += 1
                rows_read += len(rows)
                if symbols_read % 16 == 0:
                    await asyncio.sleep(0.01)
        return symbols_read, rows_read

    def _seed_proven_candle_prefixes(
        self,
        aggregator: DeferredCandleAggregator,
        symbol: str,
        rows: list[CandleRow],
        starts: dict[str, datetime],
        last_open: datetime,
    ) -> None:
        """Seed each startup window whose entire persisted prefix is finalized.

        Args:
            aggregator: The aggregator holding live inputs separately from this history.
            symbol: Native subscription symbol for the rows.
            rows: Ascending pre-cutoff persisted minutes for this symbol.
            starts: Beginning of the applicable seed window per timeframe.
            last_open: Opening time of the last minute strictly before the cut.
        """
        minute = timedelta(minutes=1)
        expected = last_open
        for row in reversed(rows):
            if row["open_at"] != expected or not row["complete"]:
                break
            expected -= minute
        candidates = rows[len(rows) - (last_open - expected) // minute :]
        candles = [self._candle_update_from_row(row, symbol) for row in candidates]
        for timeframe, start in starts.items():
            if start <= expected:
                continue
            count = (last_open - start) // minute + 1
            for candle in candles[-count:]:
                aggregator.seed_1m(timeframe, candle)
            self._record_derived_repair_unknown_stats(
                _CandleRepairKey(symbol, timeframe, start), candidates[-count:]
            )

    async def _seed_aggregator_from_db(
        self, symbols: list[str], higher: list[str], now: datetime | None = None
    ) -> None:
        """Rebuild each higher timeframe's open (or just-closed) bucket from 1m.

        After a restart the aggregator's buckets are empty, so a mid-window
        restart would otherwise truncate the current higher-TF bar (e.g. a 1d
        bar starting only from the restart time). For each higher timeframe and
        symbol, fold the persisted FINALIZED 1m of the current open window,
        EXCLUDING the current open minute — whose persisted row is a non-final
        update frame and is left for the live stream to finalize. ``get_candles``
        filters ``open_at <= end`` (inclusive), so the read ends one microsecond
        before the current minute. If ANY persisted minute in a window is NON-FINAL
        (its durable ``complete`` flag is False — e.g. an intermediate bar written
        with ``persist_intermediate_candles`` on, or a minute in progress when the
        publisher crashed), the WHOLE window is left unseeded: live frames then
        rebuild it mid-window and the aggregator's complete-window guard suppresses
        it, so a knowingly-incomplete bar is never published (it self-heals on the
        next fully-observed window). This fails safe — the worst case is a
        suppressed first window after a crash, never a stale bar. The check reads
        the persisted ``complete`` column (not a write-time heuristic), so a
        finalized illiquid bar whose last frame arrived before its minute closed —
        sealed ``complete=True`` with a pre-close ``timestamp`` by
        :class:`NativeCandleFinalizer` — is correctly treated as final.

        This synchronous seed is used by venues that bootstrap before starting
        live consumption. A minute that closes during their seed is available
        only if the venue supplies it when its consumer attaches.

        When the restart lands in the FIRST minute of a window (the current
        window has no completed minutes yet), the immediately-PREVIOUS window is
        rebuilt instead: it closed at-or-just-before the restart and its emit
        (at the boundary minute's finalize) has not happened, so reconstructing
        it lets it publish once the first live minute finalizes — never a
        duplicate, since a window cannot emit during its own first minute.

        No-op without a repository or aggregator. A wildcard (``["*"]``)
        subscription is expanded to the exchange's active instrument list (via
        :meth:`_resolve_seed_symbols`) so a subscribe-all publisher (Kraken spot,
        walutomat) rebuilds its current higher-TF buckets on restart exactly like
        the concrete-symbol publishers — without it the whole current window (most
        visibly the 24h 1d bar) is left unseeded and suppressed until the next
        rollover.

        Args:
            symbols: Symbols to seed.
            higher: Higher timeframe labels being synthesized.
            now: Reference time; defaults to the current UTC time. Injected by
                tests for deterministic window boundaries.
        """
        repository = self.repository
        aggregator = self._candle_aggregator
        if repository is None or aggregator is None:
            return
        now = now if now is not None else datetime.now(UTC)
        minute_floor = CandleAggregator._floor(now, 60)
        end = minute_floor - timedelta(microseconds=1)
        exchange = self._get_exchange_name()
        seed_symbols = await self._resolve_seed_symbols(repository, symbols, exchange, now)
        if not seed_symbols:
            return
        for timeframe in higher:
            await self._seed_timeframe_from_db(
                repository,
                aggregator,
                seed_symbols,
                timeframe,
                now,
                minute_floor,
                end,
                exchange,
            )

    async def _resolve_seed_symbols(
        self,
        repository: Repository,
        symbols: list[str],
        exchange: AllExchange,
        now: datetime,
    ) -> list[str]:
        """Resolve the concrete native symbols whose higher-TF buckets to seed.

        Concrete-symbol subscriptions seed themselves. A wildcard (``["*"]``)
        subscription is expanded to the exchange's active instrument list from the
        durable plane, so a subscribe-all publisher rebuilds its current
        higher-TF buckets on restart instead of leaving the whole current window
        unseeded (which silently stalled the 24h 1d bar for wildcard venues).

        Args:
            repository: Repository used to enumerate active instruments.
            symbols: The publisher's subscription symbol list (possibly ``["*"]``).
            exchange: Exchange whose active instruments to enumerate.
            now: Point-in-time snapshot for the active-instrument read.

        Returns:
            Concrete native symbols to seed; empty when a wildcard expansion finds
            no active instruments.
        """
        if "*" not in symbols:
            return symbols
        active = await repository.get_exchange_instruments(exchange, now)
        if not active:
            logger.warning(
                f"{self.__class__.__name__}: wildcard candle seed found no active instruments "
                f"for {exchange}; current higher-timeframe window left unseeded (it self-heals "
                "on the next fully-observed window)"
            )
            return []
        logger.info(
            f"{self.__class__.__name__}: wildcard candle seed expanded -> {len(active)} symbols"
        )
        return active

    async def _seed_timeframe_from_db(
        self,
        repository: Repository,
        aggregator: CandleAggregator,
        symbols: list[str],
        timeframe: str,
        now: datetime,
        minute_floor: datetime,
        end: datetime,
        exchange: AllExchange,
    ) -> None:
        """Given a timeframe, when restarting, then seed it from finalized 1m rows.

        Args:
            repository: Repository used for persisted 1m reads.
            aggregator: Candle aggregator being rebuilt.
            symbols: Concrete native symbols to seed.
            timeframe: Higher timeframe label to seed.
            now: Restart reference time.
            minute_floor: Current minute floor at restart.
            end: Inclusive read end just before ``minute_floor``.
            exchange: Exchange label used for the persisted read.

        Returns:
            None.

        Raises:
            Exception: Propagates repository read failures unchanged.
        """
        read_start = self._seed_read_start(aggregator, timeframe, now, end)
        if read_start is None:
            return
        for native_symbol in symbols:
            await self._seed_symbol_timeframe_from_db(
                repository,
                aggregator,
                native_symbol,
                timeframe,
                read_start,
                end,
                exchange,
                now,
                minute_floor,
            )

    def _seed_read_start(
        self, aggregator: CandleAggregator, timeframe: str, now: datetime, end: datetime
    ) -> datetime | None:
        """Given a timeframe, when seeding, then calculate the persisted read start.

        Args:
            aggregator: Candle aggregator being rebuilt.
            timeframe: Higher timeframe label to seed.
            now: Restart reference time.
            end: Inclusive read end just before the current minute.

        Returns:
            The read start datetime, or ``None`` for unsupported timeframes.

        Raises:
            This helper does not raise directly.
        """
        window_start = aggregator.window_start(timeframe, now)
        if window_start is None:
            return None
        if window_start <= end:
            return window_start
        return window_start - timedelta(seconds=aggregator.timeframe_seconds(timeframe))

    async def _seed_symbol_timeframe_from_db(
        self,
        repository: Repository,
        aggregator: CandleAggregator,
        native_symbol: str,
        timeframe: str,
        read_start: datetime,
        end: datetime,
        exchange: AllExchange,
        now: datetime,
        minute_floor: datetime,
    ) -> None:
        """Given one symbol/timeframe, when restarting, then fold complete rows.

        Args:
            repository: Repository used for persisted 1m reads.
            aggregator: Candle aggregator being rebuilt.
            native_symbol: Native symbol to seed.
            timeframe: Higher timeframe label to seed.
            read_start: Inclusive read start.
            end: Inclusive read end just before ``minute_floor``.
            exchange: Exchange label used for the persisted read.
            now: Restart reference time used as the repository ``as_of``.
            minute_floor: Current minute floor at restart.

        Returns:
            None.

        Raises:
            Exception: Propagates repository read failures unchanged.
        """
        rows = await repository.get_candles(
            native_symbol, "1m", read_start, end, exchange, now, order="asc"
        )
        candidates = [row for row in rows if row["open_at"] < minute_floor]
        if any(not row["complete"] for row in candidates):
            return
        tf_seconds = aggregator.timeframe_seconds(timeframe)
        by_window: dict[datetime, list[CandleRow]] = {}
        for row in candidates:
            open_at = row["open_at"]
            window_begin = datetime.fromtimestamp(
                int(open_at.timestamp()) // tf_seconds * tf_seconds, UTC
            )
            by_window.setdefault(window_begin, []).append(row)
            aggregator.seed_1m(timeframe, self._candle_update_from_row(row, native_symbol))
        for window_begin, window_rows in by_window.items():
            self._record_derived_repair_unknown_stats(
                _CandleRepairKey(native_symbol, timeframe, window_begin),
                window_rows,
            )

    @staticmethod
    def _candle_update_from_row(row: CandleRow, symbol: str) -> CandleUpdate:
        """Project a persisted 1m candle row to a :class:`CandleUpdate`.

        Args:
            row: Persisted 1m candle row from :meth:`Repository.get_candles`.
            symbol: Native symbol the row belongs to.

        Returns:
            A 1m :class:`CandleUpdate` suitable for the aggregator seed path.
            A null persisted ``vwap`` falls back to the close price and a null
            ``trades`` to zero, since :class:`CandleUpdate` requires concrete
            values.
        """
        vwap = row["vwap"] if row["vwap"] is not None else row["close"]
        trades = row["trades"] if row["trades"] is not None else 0
        return CandleUpdate(
            symbol=symbol,
            open=row["open"],
            high=row["high"],
            low=row["low"],
            close=row["close"],
            vwap=vwap,
            trades=trades,
            volume=row["volume"],
            interval_begin=row["open_at"],
            interval=60,
        )

    async def _tick_loop(self, symbols: list[str]) -> None:
        """Subscribe to tick data, publish to ZMQ, and hand off DB rows to the writer.

        Ingest-only: drains the exchange WS queue, publishes to ZMQ via
        ``_process_tick``, and enqueues the resulting row on
        :attr:`_tick_write_queue` for the dedicated writer task. Never
        awaits ``_flush_tick_batch`` — that responsibility lives entirely
        in :meth:`_tick_writer_loop` so SQLite commit latency cannot
        block the WS-queue consumer.

        Args:
            symbols: List of symbols to subscribe to for tick data.
        """
        if not self._exchange_client:
            logger.error(_EXCHANGE_NOT_INIT_MSG)
            return
        probe = get_probe()
        exchange = self._get_data_exchange()
        exchange_label = self._get_exchange_name()
        iterator = self._exchange_client.subscribe_ticks(symbols)
        try:
            t_iter_start = perf_counter_ns()
            async for message in iterator:
                t_after_wait = perf_counter_ns()
                probe.record("iter_wait", t_after_wait - t_iter_start)
                if not self.running:
                    break
                row = await self._process_tick(message, exchange)
                if row is not None and self._should_persist_row("ticks", exchange, message.symbol):
                    self._enqueue_tick_write(row, message.symbol, exchange_label)
                t_iter_end = perf_counter_ns()
                probe.record("tick_iter_total", t_iter_end - t_iter_start)
                probe.maybe_flush()
                t_iter_start = t_iter_end
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Tick loop error for {symbols}: {e}")
        finally:
            self._reset_quote_funding_capture()

    def _resolve_tick_instrument_label(self, instrument_public_id: str) -> str:
        """Resolve an instrument public ID to its native symbol when cached."""
        return self._instrument_id_to_symbol.get(instrument_public_id, instrument_public_id)

    def _enqueue_tick_write(
        self,
        row: TickUpsertRow,
        native_symbol: str,
        exchange_label: str,
    ) -> None:
        """Enqueue one tick row and record depth, age, or drop-oldest eviction telemetry.

        Args:
            row: Tick row ready for DB persistence.
            native_symbol: Native symbol string for per-instrument attribution.
            exchange_label: Human-readable exchange label for logs.
        """
        self._instrument_id_to_symbol[row["instrument_public_id"]] = native_symbol
        self._tick_writer_telemetry.sync_bounds(exchange_label, self._tick_write_queue.maxsize)
        evicted = _enqueue_or_drop_oldest_tick_write(
            self._tick_write_queue, row, exchange_label, emit_log=False
        )
        if evicted is None:
            self._tick_writer_telemetry.record_enqueue(self._tick_write_queue.qsize())
            return
        self._tick_writer_telemetry.record_eviction(
            evicted,
            self._resolve_tick_instrument_label(evicted["instrument_public_id"]),
            self._tick_write_queue.qsize(),
        )

    def _tick_writer_snapshot(self) -> JsonObject:
        """Return the current tick-writer telemetry snapshot for heartbeats and status."""
        self._tick_writer_telemetry.sync_bounds(
            str(self._get_exchange_name()), self._tick_write_queue.maxsize
        )
        return self._tick_writer_telemetry.snapshot(
            queue_depth=self._tick_write_queue.qsize(),
            in_flight_rows=len(self._tick_writer_pending_batch),
        )

    async def _tick_writer_loop(self) -> None:
        """Drain :attr:`_tick_write_queue` and flush ticks to the database.

        Drain semantics: the loop continues as long as the publisher is
        running OR the write queue still has items OR an in-flight batch
        hasn't been flushed yet. This guarantees a graceful shutdown
        cannot leave persisted-but-not-flushed rows in memory.

        ``task_done()`` accounting: every successful ``put`` on
        :attr:`_tick_write_queue` must be matched by exactly one
        ``task_done()`` call somewhere downstream — either at flush time
        (one per row in the batch) or at drop-oldest time (one per
        evicted row, handled by :func:`_enqueue_or_drop_oldest_tick_write`).
        Without this, :meth:`asyncio.Queue.join` in :meth:`stop` would
        deadlock.

        ``timeout <= 0`` branch: :meth:`_batch_age_remaining` legitimately
        returns ``0.0`` when the batch is already past its age budget.
        ``asyncio.wait_for(get(), timeout=0.0)`` would raise
        ``TimeoutError`` even with items queued, so the loop flushes the
        current batch immediately and `continue`s instead.
        """
        state = _WriterBatchState[TickUpsertRow]([])
        self._tick_writer_pending_batch = state.batch
        self._tick_writer_backoff_s = _WRITER_RECONNECT_INITIAL_BACKOFF_S
        try:
            while True:
                try:
                    async with self._open_tick_writer_session() as writer_session:
                        self._tick_writer_session = writer_session
                        try:
                            await self._drain_writer_session(
                                self._tick_write_queue,
                                state,
                                self._tick_batch_max_rows,
                                _TICK_WRITER_SHUTDOWN_POLL_S,
                                self._flush_tick_writer_batch,
                            )
                        finally:
                            self._tick_writer_session = None
                    return
                except _WriterSessionLostError as exc:
                    state.started_at = 0.0
                    self._tick_writer_telemetry.sync_bounds(
                        str(self._get_exchange_name()), self._tick_write_queue.maxsize
                    )
                    self._tick_writer_telemetry.record_retry_delay(
                        len(state.batch), self._tick_write_queue.qsize()
                    )
                    if self._writer_recovery_finished(self._tick_write_queue, state):
                        return
                    self._tick_writer_backoff_s = await self._writer_recovery_backoff(
                        "tick", self._tick_writer_backoff_s, len(state.batch), exc
                    )
        finally:
            self._tick_writer_pending_batch = []

    @contextlib.asynccontextmanager
    async def _open_tick_writer_session(self) -> AsyncIterator[AsyncSession | None]:
        """Open the writer task's long-lived database session.

        When the publisher has a real repository attached (production
        path), yields an ``AsyncSession`` opened from
        ``self.repository.session()`` that the writer reuses across every
        flush. Holding one session for the writer's lifetime amortises
        the SQLite per-flush connection-acquire cost — under ``NullPool``
        a fresh session opens a new connection every time, which
        dominated the publisher's CPU once Core bulk insert eliminated
        the ORM overhead.

        When the repository is absent (tests / partial setup) yields
        ``None``; ``_flush_tick_batch`` then falls back to the no-session
        ``repository.upsert_ticks(batch)`` path, which is still correct
        but commits per flush instead of per writer-lifetime.

        Yields:
            ``AsyncSession`` bound to the repository's writer connection,
            or ``None`` when no repository is available.
        """
        if self.repository is None:
            yield None
            return
        async with self.repository.session() as session:
            yield session

    async def _flush_tick_writer_batch(self, batch: list[TickUpsertRow]) -> None:
        """Flush the writer batch and balance the queue's ``task_done`` debt.

        Extracted from :meth:`_tick_writer_loop` so the same flush +
        accounting sequence is reused by all four exit branches (shutdown
        drain, age-expired, get-timeout, size-trigger) without
        duplicating the loop body.

        Captures ``flushed_count`` **before** awaiting the flush so a
        future mutation of ``batch`` during ``_flush_tick_batch`` cannot
        desync the ``task_done`` count.

        Args:
            batch: In-flight write batch. Cleared in place on a
                successful flush; left empty otherwise. Callers reset
                their own ``batch_start`` cursor after this returns.
        """
        if not batch:
            return
        flushed_count = len(batch)
        await self._flush_tick_batch(batch)
        for _ in range(flushed_count):
            self._tick_write_queue.task_done()
        batch.clear()

    async def _process_tick(
        self, message: TickerUpdate, exchange: MarketDataExchange
    ) -> TickUpsertRow | None:
        """Build tick message, publish to ZMQ, and return a DB row.

        Publish-first: ZMQ delivery happens before instrument resolution.
        Returns None when instrument is unknown (ZMQ still delivered).

        Tick-probe stages recorded here (enabled by
        ``SNAPPER_TICK_PROBE``):

        * ``build_topic`` — topic f-string assembly
        * ``build_tick_model`` — Pydantic ``TickData(...)`` construction
        * ``ensure_instrument`` — symbol → instrument cache lookup
        * ``build_row`` — ``_build_tick_row`` dict assembly
        * ``tick_total`` — end-to-end cost from method entry

        Args:
            message: Raw ticker update from exchange client.
            exchange: Exchange name for message provenance.
        """
        self._mark_feed_message()
        probe = get_probe()
        t_start = perf_counter_ns()
        native_symbol = message.symbol
        received_at = datetime.now(UTC)
        if self._quote_funding_capture is not None and message.quote_received_at is not None:
            self._quote_funding_capture.observe(message, message.quote_received_at)
        self._last_data_timestamps[native_symbol] = received_at.timestamp() * 1000
        payload_key: tuple[TickPayloadValue, ...] = (
            message.bid,
            message.bid_qty,
            message.ask,
            message.ask_qty,
            message.last,
            message.volume,
            message.vwap,
            message.low,
            message.high,
            message.change,
            message.change_pct,
            message.is_delayed,
            message.is_extended_hours,
        )
        if self._last_tick_payload.get(native_symbol) == payload_key:
            return None
        self._last_tick_payload[native_symbol] = payload_key
        topic = self._build_data_topic(native_symbol, MarketDataTypeEnum.TICKS)
        t_after_topic = perf_counter_ns()
        probe.record("build_topic", t_after_topic - t_start)
        frame_origin, frame_window_start, frame_window_end = self._get_frame_provenance()
        tick_msg = TickData(
            public_id=str(uuid7()),
            timestamp=received_at,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            exchange=exchange,
            instrument=native_symbol,
            volume=message.volume,
            bid=message.bid if not math.isclose(message.bid, 0.0) else None,
            ask=message.ask if not math.isclose(message.ask, 0.0) else None,
            last=message.last,
            is_delayed=message.is_delayed,
            is_extended_hours=message.is_extended_hours,
            origin=frame_origin,
            replay_window_start=frame_window_start,
            replay_window_end=frame_window_end,
            source_at=message.venue_timestamp,
        )
        t_after_build = perf_counter_ns()
        probe.record("build_tick_model", t_after_build - t_after_topic)
        await self._publish_message(topic, tick_msg)
        t_before_instr = perf_counter_ns()
        instrument_public_id = await self._ensure_instrument(native_symbol)
        t_after_instr = perf_counter_ns()
        probe.record("ensure_instrument", t_after_instr - t_before_instr)
        if instrument_public_id is None:
            probe.record("tick_total", t_after_instr - t_start)
            return None
        row = self._build_tick_row(tick_msg, instrument_public_id)
        t_end = perf_counter_ns()
        probe.record("build_row", t_end - t_after_instr)
        probe.record("tick_total", t_end - t_start)
        return row

    async def _trade_loop(self, symbols: list[str]) -> None:
        """Subscribe to trade data, publish to ZMQ, and hand off DB rows to the writer.

        Ingest-only mirror of :meth:`_tick_loop`:
        drains the exchange WS iterator, publishes to ZMQ via
        :meth:`_process_trade`, and enqueues the resulting row on
        :attr:`_trade_write_queue` for the dedicated writer task.
        Never awaits ``_flush_trade_batch`` — that responsibility
        lives entirely in :meth:`_trade_writer_loop` so SQLite
        commit latency cannot block the WS-queue consumer.

        Args:
            symbols: List of symbols to subscribe to for trade data.
        """
        if not self._exchange_client:
            logger.error(_EXCHANGE_NOT_INIT_MSG)
            return
        trade_symbols = self._symbols_for_trade_loop(symbols)
        if not trade_symbols:
            logger.info(f"{self._get_exchange_name()}: Trade loop has no eligible symbols")
            return
        trade_probe = get_trade_probe()
        exchange = self._get_data_exchange()
        exchange_label = self._get_exchange_name()
        iterator = self._exchange_client.subscribe_trades(trade_symbols)
        try:
            t_iter_start = perf_counter_ns()
            async for trade_update in iterator:
                t_after_wait = perf_counter_ns()
                trade_probe.record("iter_wait", t_after_wait - t_iter_start)
                if not self.running:
                    break
                row = await self._process_trade(trade_update, exchange)
                if row is not None and self._should_persist_row(
                    "trades", exchange, trade_update.symbol
                ):
                    _enqueue_or_drop_oldest_trade_write(
                        self._trade_write_queue, row, exchange_label
                    )
                    self._set_trade_dedup_state(trade_update, _TradeDedupState.OBLIGATED)
                t_iter_end = perf_counter_ns()
                trade_probe.record("trade_iter_total", t_iter_end - t_iter_start)
                trade_probe.maybe_flush()
                t_iter_start = t_iter_end
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Trade loop error for {trade_symbols}: {e}")

    async def _trade_writer_loop(self) -> None:
        """Drain :attr:`_trade_write_queue` and flush trades to the database.

        Mirror of :meth:`_tick_writer_loop` — see that docstring for the
        drain / ``task_done`` / ``timeout <= 0`` invariants. Trade
        volume is ~10-50× lower than ticks (one row per executed
        trade reported by the exchange), so the queue cap is
        ``_TRADE_WRITE_QUEUE_MAX``.
        """
        state = _WriterBatchState[TradeUpsertRow](self._trade_writer_pending_batch)
        backoff_s = _WRITER_RECONNECT_INITIAL_BACKOFF_S
        while True:
            try:
                async with self._open_trade_writer_session() as writer_session:
                    self._trade_writer_session = writer_session
                    try:
                        await self._drain_writer_session(
                            self._trade_write_queue,
                            state,
                            self._trade_batch_max_rows,
                            _TRADE_WRITER_SHUTDOWN_POLL_S,
                            self._flush_trade_writer_batch,
                        )
                    finally:
                        self._trade_writer_session = None
                return
            except _WriterSessionLostError as exc:
                if self._writer_recovery_finished(self._trade_write_queue, state):
                    return
                state.started_at = 0.0
                backoff_s = await self._writer_recovery_backoff(
                    "trade", backoff_s, len(state.batch), exc
                )
            except (DBAPIError, _TradeWriterBlockedError) as exc:
                if self._writer_recovery_finished(self._trade_write_queue, state):
                    return
                state.started_at = 0.0
                backoff_s = await self._trade_writer_blocked_backoff(
                    backoff_s, len(state.batch), exc
                )

    @staticmethod
    async def _trade_writer_blocked_backoff(
        backoff_s: float,
        held_rows: int,
        exc: BaseException,
    ) -> float:
        """Pause before retrying a retained statement-blocked trade batch.

        Args:
            backoff_s: Current exponential backoff delay.
            held_rows: Rows retained in the in-flight batch.
            exc: Statement-shaped failure that blocked persistence.

        Returns:
            The next capped exponential backoff delay.
        """
        logger.error(
            f"trade writer blocked by statement error ({exc}); retrying in "
            f"{backoff_s:.1f}s with {held_rows} rows held"
        )
        await asyncio.sleep(backoff_s)
        return min(backoff_s * 2.0, _WRITER_RECONNECT_MAX_BACKOFF_S)

    @contextlib.asynccontextmanager
    async def _open_trade_writer_session(self) -> AsyncIterator[AsyncSession | None]:
        """Open the trade writer task's long-lived database session.

        Mirror of :meth:`_open_tick_writer_session`. When the
        publisher has a real repository attached, yields a single
        ``AsyncSession`` reused across every trade flush so the
        per-flush connection-acquire cost amortises over the writer
        task's lifetime.

        Yields:
            ``AsyncSession`` bound to the repository's writer
            connection, or ``None`` when no repository is available.
        """
        if self.repository is None:
            yield None
            return
        async with self.repository.session() as session:
            yield session

    async def _flush_trade_writer_batch(self, batch: list[TradeUpsertRow]) -> None:
        """Flush the trade writer batch and balance the queue ``task_done`` debt.

        Mirror of :meth:`_flush_tick_writer_batch`. Captures
        ``flushed_count`` before awaiting the flush so a future
        mutation of ``batch`` during ``_flush_trade_batch`` cannot
        desync the ``task_done`` count.

        Records ``writer_flush_total`` on the trade probe (enabled by
        ``SNAPPER_TRADE_PROBE``) covering the full flush cycle: the
        ``_flush_trade_batch`` await plus ``task_done`` bookkeeping
        plus the in-place clear.

        Args:
            batch: In-flight write batch. Cleared after commit or
                completed bad-row isolation and retained on retryable
                or statement-shaped failure.
        """
        if not batch:
            return
        trade_probe = get_trade_probe()
        t_start = perf_counter_ns()
        flushed_count = len(batch)
        await self._flush_trade_batch(batch)
        for _ in range(flushed_count):
            self._trade_write_queue.task_done()
        batch.clear()
        trade_probe.record("writer_flush_total", perf_counter_ns() - t_start)

    async def _process_trade(
        self, trade: TradeUpdate, exchange: MarketDataExchange
    ) -> TradeUpsertRow | None:
        """Build trade message, publish to ZMQ, and return a DB row.

        First sightings reach ZMQ before instrument resolution. Redeliveries
        already marked published retry row construction without publishing
        again. Returns None while the instrument remains unknown.

        Trade-probe stages recorded here (enabled by
        ``SNAPPER_TRADE_PROBE``):

        * ``build_topic`` -- topic f-string assembly
        * ``build_trade_model`` -- Pydantic ``TradeData(...)`` construction
        * ``publish`` -- end-to-end ``_publish_message`` cost for first
          sightings, or the skipped stage for published redeliveries
        * ``ensure_instrument`` -- symbol -> instrument cache lookup
        * ``build_row`` -- ``_build_trade_row`` dict assembly
        * ``trade_total`` -- end-to-end cost from method entry

        Args:
            trade: Raw trade update from exchange client.
            exchange: Exchange name for message provenance.
        """
        self._mark_feed_message()
        trade_probe = get_trade_probe()
        t_start = perf_counter_ns()
        native_symbol = trade.symbol
        received_at = datetime.now(UTC)
        self._last_data_timestamps[native_symbol] = received_at.timestamp() * 1000
        dedup_state = self._get_trade_dedup_state(trade)
        if dedup_state is _TradeDedupState.OBLIGATED:
            self._record_trade_dedup_drop(exchange)
            return None
        skip_publish = dedup_state is _TradeDedupState.PUBLISHED
        if dedup_state is None:
            self._set_trade_dedup_state(trade, _TradeDedupState.PUBLISHED)
        topic = self._build_data_topic(native_symbol, MarketDataTypeEnum.TRADES)
        t_after_topic = perf_counter_ns()
        trade_probe.record("build_topic", t_after_topic - t_start)
        frame_origin, frame_window_start, frame_window_end = self._get_frame_provenance()
        trade_msg = TradeData(
            public_id=str(uuid7()),
            timestamp=received_at,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            exchange=exchange,
            instrument=native_symbol,
            executed_at=trade.timestamp,
            price=trade.price,
            volume=trade.quantity,
            side=trade.side if trade.side in (TradeSideEnum.BUY, TradeSideEnum.SELL) else None,
            trade_id=trade.trade_id,
            origin=frame_origin,
            replay_window_start=frame_window_start,
            replay_window_end=frame_window_end,
        )
        t_after_build = perf_counter_ns()
        trade_probe.record("build_trade_model", t_after_build - t_after_topic)
        if not skip_publish:
            await self._publish_message(topic, trade_msg)
        t_after_publish = perf_counter_ns()
        trade_probe.record("publish", t_after_publish - t_after_build)
        instrument_public_id = await self._ensure_instrument(native_symbol)
        t_after_instr = perf_counter_ns()
        trade_probe.record("ensure_instrument", t_after_instr - t_after_publish)
        if instrument_public_id is None:
            trade_probe.record("trade_total", t_after_instr - t_start)
            return None
        row = self._build_trade_row(trade_msg, instrument_public_id)
        t_end = perf_counter_ns()
        trade_probe.record("build_row", t_end - t_after_instr)
        trade_probe.record("trade_total", t_end - t_start)
        return row

    def _get_trade_dedup_state(self, trade: TradeUpdate) -> _TradeDedupState | None:
        """Return a trade id's delivery state and refresh its LRU position."""
        if trade.trade_id is None:
            return None
        cache = self._seen_trade_ids.get(trade.symbol)
        if cache is None:
            return None
        state = cache.get(trade.trade_id)
        if state is not None:
            cache.move_to_end(trade.trade_id)
        return state

    def _set_trade_dedup_state(self, trade: TradeUpdate, state: _TradeDedupState) -> None:
        """Set a trade id's delivery state while enforcing the LRU bound."""
        if trade.trade_id is None:
            return
        cache = self._seen_trade_ids.get(trade.symbol)
        if cache is None:
            cache = collections.OrderedDict[str, _TradeDedupState]()
            self._seen_trade_ids[trade.symbol] = cache
        cache[trade.trade_id] = state
        cache.move_to_end(trade.trade_id)
        while len(cache) > _TRADE_ID_LRU_MAX_PER_SYMBOL:
            cache.popitem(last=False)

    async def _publish_message(
        self, topic: str, message: MarketDataMessage
    ) -> MarketDataMessage | None:
        """Send a complete market data message to ZMQ topic.

        Args:
            topic: ZMQ topic string for message routing.
            message: Complete market data message with provenance set.

        Returns:
            The message if sent, or None if not published.
        """
        if not self.msg_publisher or not self.running:
            return None
        try:
            await self.msg_publisher.send(topic, message)
            logger.debug(f"Published {message.type} for {topic}")
            return message
        except Exception as e:
            if topic in self._unknown_symbols_logged:
                logger.debug(f"Error publishing message (already-logged topic '{topic}'): {e}")
            else:
                logger.error(f"Error publishing message: {e}")
                self._unknown_symbols_logged.add(topic)
            return None

    async def _heartbeat_loop(self) -> None:
        """Periodically publish heartbeat messages with status."""
        component_name = self._get_heartbeat_component()
        while self.running:
            try:
                await asyncio.sleep(self.settings.zmq_heartbeat_interval_ms / 1000.0)
                if not self.running:
                    break
                await self._heartbeat_tick(component_name)
            except FeedDarkTooLongError:
                raise
            except Exception as e:
                logger.error(f"Heartbeat error: {e}")

    def _market_schedule_state(self, now_utc: datetime) -> tuple[bool, datetime | None]:
        """Return the venue's ``(market_closed, next_open)`` for the heartbeat.

        The base publisher has no market calendar: its venue trades
        continuously (crypto) or its schedule is unmodeled, so it always
        reports open. A publisher whose venue has scheduled closures
        (e.g. CME futures) overrides this to consult its calendar, so the
        heartbeat can carry a market-closed state plus the reopen instant
        instead of a misleading multi-hour data lag while the market is shut.

        Args:
            now_utc: Reference instant; a naive value is assumed UTC.

        Returns:
            A ``(market_closed, next_open)`` pair; ``(False, None)`` when
            the venue is open or has no market calendar.
        """
        return (False, None)

    def _venue_feed_health(self) -> VenueFeedHealth:
        """Return venue-specific heartbeat facts contributed by this publisher.

        The base publisher has no venue-specific health of its own: its
        heartbeat carries the standard symbol/liveness keys and escalates only
        on write-buffer flush errors. A publisher whose exchange client refuses
        data for venue-specific reasons (Walutomat's fail-closed mark refusals)
        overrides this to expose that state, so a refusal is legible on the
        status surface instead of only in a log line that has scrolled away.

        The one fact the base DOES contribute is the minute-completion sweep
        ledger, and only when an emitter exists. A hole in the 1m plane is
        supposed to mean "we were not listening", and that reading is worthless
        unless an operator can see WHICH gate refused and how often; the ledger
        is that surface. Publishers without an emitter contribute nothing, so
        their heartbeat is byte-identical to before this hook existed.

        Returns:
            The venue's extra ``meta`` keys and its degraded flag; empty and
            healthy when the publisher contributes nothing.
        """
        meta: JsonObject = {}
        emitter = self._minute_emitter
        if emitter is not None:
            meta["minute_completion"] = emitter.counters()
        trade_candles = self._trade_candle_health()
        if trade_candles:
            meta["trade_candles"] = trade_candles
        return VenueFeedHealth(meta=meta, degraded=False)

    async def _heartbeat_tick(self, component_name: str) -> None:
        """Compute and publish one heartbeat with honest status.

        Runs the full per-tick sequence: bump the sequence counter,
        compute the data-lag figure, run the dark-feed liveness guard,
        collect the venue's own health contribution, then build and publish
        the heartbeat message. Status computation must never be skipped or
        reordered (#145 P2-1 honest heartbeats).

        ``status`` is WARNING when the write buffer has flush errors OR the
        venue reports itself degraded (:meth:`_venue_feed_health`), and the
        venue's keys ride under ``meta.venue`` so a venue-specific fault - a
        chronically refused symbol, say - reaches the operator through the
        heartbeat rather than through a log line alone, without any venue
        being able to overwrite the standard keys.

        Args:
            component_name: Heartbeat component identity for topic and
                message provenance.

        Raises:
            FeedDarkTooLongError: When the liveness guard decides the
                feed has been dark beyond the exit ceiling.
        """
        self.heartbeat_seq += 1
        max_lag_ms = self._compute_max_lag_ms()
        self._check_feed_liveness()
        venue_health = self._venue_feed_health()
        now = datetime.now(UTC)
        market_closed, next_open = self._market_schedule_state(now)
        hb_topic = heartbeat_topic_from_component(component_name)
        hb_meta: JsonObject = {
            "symbols": list(self.symbols),
            "symbol_count": len(self.symbols),
            "running": self.running,
            "candle_rows_lost": self._candle_rows_lost,
            "tick_writer": self._tick_writer_snapshot(),
        }
        tick_degraded_reason = self._tick_writer_telemetry.degraded_reason()
        if tick_degraded_reason is not None:
            hb_meta[DEGRADED_CODE_META_KEY] = DEGRADED_TICK_PERSISTENCE_LOSS
            hb_meta[DEGRADED_REASON_META_KEY] = tick_degraded_reason
        if venue_health.meta:
            hb_meta[_VENUE_META_KEY] = dict(venue_health.meta)
        hb_msg = HeartbeatData(
            public_id=str(uuid7()),
            timestamp=now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(hb_topic),
            component=component_name,
            sequence=self.heartbeat_seq,
            status=(
                HealthStatusEnum.WARNING
                if any(self._flush_errors.values())
                or venue_health.degraded
                or tick_degraded_reason is not None
                else HealthStatusEnum.HEALTHY
            ),
            lag_ms=max_lag_ms,
            market_closed=market_closed,
            next_open=next_open,
            meta=hb_meta,
        )
        await self._publish_heartbeat(hb_topic, hb_msg)

    def _lag_tracked_symbols(self) -> list[str]:
        """Return every symbol whose individual lag the heartbeat must reflect.

        The set is the UNION of two sources, and it has to be, because neither
        alone covers the venues this base class serves:

        - the concrete entries of ``self.symbols``, which is what an
          explicit-list subscription knows; and
        - the keys of ``_last_data_timestamps``, which is what a wildcard
          subscription knows.

        Under ``["*"]`` the first source contains only the sentinel — a
        request, not an identity — while deliveries and the subscribe-time
        seed both write concrete native keys into the second. Iterating
        ``self.symbols`` alone therefore looked up ``"*"``, found nothing and
        fell back to the feed-level figure for the whole feed, so a pair that
        delivered and then went dark was invisible on the venue configuration
        that ships by default (every exchange defaults to ``["*"]``).

        Returns:
            Sorted concrete symbols; empty when the publisher has neither a
            concrete subscription nor any observed or seeded symbol.
        """
        tracked = {symbol for symbol in self.symbols if symbol != _WILDCARD_SYMBOL}
        tracked.update(self._last_data_timestamps)
        return sorted(tracked)

    def _compute_max_lag_ms(self) -> int:
        """Compute the worst per-symbol data lag in milliseconds.

        Lag is computed over :meth:`_lag_tracked_symbols` — the union of the
        concrete subscription and every symbol that has been seeded or has
        ever delivered — so three distinct failures all surface as real,
        growing lag rather than as the feed-level figure:

        - a symbol that delivered and then went dark (its timestamp stops
          advancing while the feed stays busy);
        - a symbol that has never delivered but was seeded at subscribe time
          (:meth:`_seed_symbol_lag_baseline`), which reports the time since
          SUBSCRIPTION; and
        - under a wildcard subscription, both of the above for any pair the
          venue could name through :meth:`_wildcard_symbol_universe`.

        That coverage is load-bearing: the feed-level dark interval is the
        time since the last message from ANY symbol, which is near zero
        whenever the venue's other symbols are healthy, so a single dark
        symbol on a busy feed read as healthy forever after every restart.

        The feed-level fallback now applies in exactly two cases. First, when
        nothing is tracked at all — no concrete symbol subscribed, nothing
        seeded and nothing ever delivered — which covers a publisher with an
        empty symbol list and an unexpanded wildcard on a venue that cannot
        name its universe. Second, per symbol, for a tracked symbol with no
        timestamp, which is unreachable through the union above and remains
        only as a defensive floor. In both the feed-level dark interval is the
        honest figure: it stops a publisher receiving nothing (e.g. a closed
        FX venue) from reporting a misleading ``0ms`` that reads as fresh
        real-time data.

        Returns:
            Maximum lag across every tracked symbol, in milliseconds; the
            feed-level dark interval when none are tracked.
        """
        feed_lag_ms = int((monotonic() - self._last_message_at) * 1000)
        tracked = self._lag_tracked_symbols()
        if not tracked:
            return feed_lag_ms
        current_time = datetime.now(UTC).timestamp() * 1000
        max_lag_ms = 0
        for symbol in tracked:
            last_data_time = self._last_data_timestamps.get(symbol)
            lag_ms = feed_lag_ms if last_data_time is None else int(current_time - last_data_time)
            max_lag_ms = max(max_lag_ms, lag_ms)
        return max_lag_ms

    def _check_feed_liveness(self) -> None:
        """Run the dark-feed liveness guard for the current tick.

        When the recovery threshold is enabled and no message has
        arrived for longer than it, spawn a recovery attempt; when the
        feed stays dark past ``_DARK_FEED_EXIT_CEILING_S`` despite
        recovery, escalate to a process exit. Public VPN wait episodes
        suspend both guards and give the recovering feed time to deliver
        frames after a route returns.

        Separately, for venues with a dedicated live candle source
        (``_candle_liveness_threshold_s() > 0``) that are actually consuming
        one (``_consumes_native_candles`` — guards the degenerate
        ``timeframes=[]`` config where no candle is ever subscribed, which
        would otherwise churn), spawn a recovery when no live candle has
        arrived venue-wide for longer than that threshold even though ticks
        or trades keep the shared message watchdog satisfied. This catches a silent candle-source stall;
        it never escalates to a process exit, because a candle-only stall
        with a live trade channel must not kill the trade feed — the
        WS-restart recovery re-subscribes the dead channel instead.

        On a candle venue BOTH triggers spawn with
        ``require_candle_progress=True`` so recovery is only declared
        successful once a live candle resumes (not merely trades). This
        also closes a general-outage race: after a long full-dark recovery
        a candle-blind success would release the lock while candles are
        still arriving, and the candle branch would immediately restart the
        just-restored socket.

        Raises:
            FeedDarkTooLongError: When the feed has been dark beyond the
                exit ceiling and the launcher must restart the publisher.
        """
        now = monotonic()
        if self._public_egress_wait_active():
            public_egress_pool(get_egress_pool()).has_available(
                exchange=self._get_exchange_name(), record_wait=True
            )
            self._public_egress_watchdog_since = now
            return
        candle_threshold_s = self._candle_liveness_threshold_s()
        candle_venue = candle_threshold_s > 0 and self._consumes_native_candles
        threshold_s = self._get_liveness_recovery_threshold_s()
        if threshold_s > 0:
            stale_for = now - max(self._last_message_at, self._public_egress_watchdog_since)
            if stale_for > threshold_s:
                self._spawn_recovery(
                    reason=f"no_messages_for_{stale_for:.0f}s",
                    require_candle_progress=candle_venue,
                )
            if stale_for > _DARK_FEED_EXIT_CEILING_S:
                logger.error(
                    f"{self._get_exchange_name()}: feed dark for {stale_for:.0f}s "
                    f"(> {_DARK_FEED_EXIT_CEILING_S:.0f}s ceiling) despite recovery; "
                    "exiting for launcher restart"
                )
                raise FeedDarkTooLongError(f"{self._get_exchange_name()} dark for {stale_for:.0f}s")
        if candle_venue:
            candle_stale_for = now - max(
                self._last_candle_msg_at, self._public_egress_watchdog_since
            )
            if candle_stale_for > candle_threshold_s:
                self._spawn_recovery(
                    reason=f"no_candles_for_{candle_stale_for:.0f}s",
                    require_candle_progress=True,
                )

    def _public_egress_wait_active(self) -> bool:
        """Report an outstanding wait before starting recovery or applying liveness limits."""
        return public_egress_pool(get_egress_pool()).is_waiting_for_public_vpn(
            self._get_exchange_name()
        )

    async def _publish_heartbeat(self, topic: str, message: HeartbeatData) -> None:
        """Send a complete heartbeat message to ZMQ.

        Args:
            topic: Heartbeat ZMQ topic string.
            message: Complete HeartbeatData with provenance set.
        """
        if not self.msg_publisher or not self.running:
            return
        try:
            await self.msg_publisher.send(topic, message)
        except Exception as e:
            logger.error(f"Error publishing heartbeat: {e}")

    def _build_candle_row(
        self,
        candle_msg: CandleData,
        instrument_public_id: str,
        *,
        source: str = "native",
        complete: bool = True,
        price_basis: str | None = None,
    ) -> CandleUpsertRow:
        """Build a CandleUpsertRow from a published CandleData message.

        Args:
            candle_msg: Published CandleData with OHLCV fields.
            instrument_public_id: Resolved instrument identity.
            source: Provenance tag — ``native`` for exchange-native frames
                (all 1m), ``synthesized`` for aggregator higher-TF rollups.
            complete: Whether the bar's window has closed. For native frames it
                carries the window-closed flag (False for an in-progress minute,
                True once elapsed / when sealed by the finalizer); for synthesized
                bars it carries the aggregator bucket's trustworthy-boundary flag.
            price_basis: Which price the bar was marked on
                (:data:`snapper.core.types.PriceBasis`). ``None`` writes NULL,
                the honest label for a venue whose convention is undeclared.

        Returns:
            Fully materialized row dict ready for repository upsert.
        """
        return {
            "public_id": candle_msg.public_id,
            "instrument_public_id": instrument_public_id,
            "open_at": candle_msg.open_at,
            "timestamp": candle_msg.timestamp,
            "timeframe": candle_msg.timeframe or "1m",
            "open": candle_msg.open if candle_msg.open is not None else candle_msg.close,
            "high": candle_msg.high if candle_msg.high is not None else candle_msg.close,
            "low": candle_msg.low if candle_msg.low is not None else candle_msg.close,
            "close": candle_msg.close if candle_msg.close is not None else 0.0,
            "volume": float(candle_msg.volume),
            "vwap": candle_msg.vwap if candle_msg.vwap is not None else candle_msg.close,
            "trades": candle_msg.trades if candle_msg.trades is not None else 0,
            "source": source,
            "complete": complete,
            "price_basis": price_basis,
            "session_id": candle_msg.session_id,
            "sequence_id": candle_msg.sequence_id,
        }

    def _build_tick_row(self, tick_msg: TickData, instrument_public_id: str) -> TickUpsertRow:
        """Build a TickUpsertRow from a published TickData message.

        Args:
            tick_msg: Published TickData with bid/ask/last/volume.
            instrument_public_id: Resolved instrument identity.

        Returns:
            Fully materialized row dict ready for repository upsert.
        """
        return {
            "public_id": tick_msg.public_id,
            "instrument_public_id": instrument_public_id,
            "timestamp": tick_msg.timestamp,
            "bid": tick_msg.bid,
            "ask": tick_msg.ask,
            "last": tick_msg.last,
            "volume": tick_msg.volume,
            "session_id": tick_msg.session_id,
            "sequence_id": tick_msg.sequence_id,
        }

    def _build_trade_row(
        self, trade_msg: TradeData, instrument_public_id: str
    ) -> TradeUpsertRow | None:
        """Build a TradeUpsertRow from a published TradeData message.

        Args:
            trade_msg: Published TradeData with price/volume/side.
            instrument_public_id: Resolved instrument identity.

        Returns:
            Fully materialized row ready for repository upsert, or ``None``
            when the required venue execution time is missing.
        """
        executed_at = trade_msg.executed_at
        if executed_at is None:
            self._record_trade_missing_executed_at_drop(trade_msg)
            return None
        return {
            "public_id": trade_msg.public_id,
            "instrument_public_id": instrument_public_id,
            "timestamp": trade_msg.timestamp,
            "executed_at": executed_at,
            "price": trade_msg.price,
            "size": trade_msg.volume,
            "side": trade_msg.side or "",
            "trade_id": trade_msg.trade_id,
            "session_id": trade_msg.session_id,
            "sequence_id": trade_msg.sequence_id,
        }

    async def _flush_candle_batch(self, batch: list[CandleUpsertRow]) -> None:
        """Flush candle batch to DB. On IntegrityError, retry row-by-row.

        Mirrors :meth:`_flush_tick_batch`'s writer-session pattern:
        when the candle writer task injected a pinned session via
        :meth:`_open_candle_writer_session`, the upsert runs on that
        session without acquiring a fresh DBAPI connection per
        flush, and this method commits explicitly afterwards.

        PostgreSQL lock acquisition failures (SQLSTATE ``55P03``) retain
        the exact batch and dependent repairs through writer recovery.
        Other non-disconnect failures retain their existing disposition.

        Args:
            batch: List of candle rows to persist.
        """
        if not batch:
            return
        repository = self._require_repository()
        try:
            writer_session = self._candle_writer_session
            if writer_session is not None:
                await repository.upsert_candles(batch, session=writer_session)
                await writer_session.commit()
            else:
                await repository.upsert_candles(batch)
            self._mark_candle_writes_committed(batch)
            self._flush_errors["candle"] = 0
            self._candle_timeout_retries = 0
        except IntegrityError:
            writer_session = self._candle_writer_session
            if writer_session is not None:
                with contextlib.suppress(Exception):
                    await writer_session.rollback()
            await self._flush_candle_batch_row_by_row(batch)
        except Exception as e:
            self._flush_errors["candle"] += 1
            logger.error(f"Candle batch flush failed ({len(batch)} rows): {e}")
            writer_session = self._candle_writer_session
            if writer_session is not None:
                with contextlib.suppress(Exception):
                    await writer_session.rollback()
            if _candle_write_needs_recovery(e) or self._retry_timed_out_candle_write(e):
                raise _WriterSessionLostError(f"SQLSTATE={_database_sqlstate(e)}: {e}") from e
            self._lose_candle_writes(batch, e)

    async def _flush_single_candle_row(self, row: CandleUpsertRow) -> bool:
        """Flush one candle row during row-by-row fallback.

        Args:
            row: Candle row to persist.

        Returns:
            True when the row hit a generic non-disconnect failure,
            otherwise False.

        Raises:
            _WriterSessionLostError: If the row failure indicates a lost
                writer session or PostgreSQL lock acquisition failure.
        """
        repository = self._require_repository()
        writer_session = self._candle_writer_session
        try:
            if writer_session is not None:
                await repository.upsert_candles([row], session=writer_session)
                await writer_session.commit()
            else:
                await repository.upsert_candles([row])
            self._mark_candle_writes_committed([row])
            return False
        except IntegrityError as exc:
            logger.warning(
                f"Candle upsert skipped: instrument={row.get('instrument_public_id')}, "
                f"open_at={row.get('open_at')}, error={exc}"
            )
            if writer_session is not None:
                with contextlib.suppress(Exception):
                    await writer_session.rollback()
            self._candle_rows_lost += 1
            self._forget_candle_write_sequence(row)
            return False
        except Exception as e:
            self._flush_errors["candle"] += 1
            logger.error(f"Candle row flush failed: {e}")
            if writer_session is not None:
                with contextlib.suppress(Exception):
                    await writer_session.rollback()
            if _candle_write_needs_recovery(e) or self._retry_timed_out_candle_write(e):
                raise _WriterSessionLostError(f"SQLSTATE={_database_sqlstate(e)}: {e}") from e
            self._lose_candle_writes([row], e)
            return True

    @staticmethod
    def _retain_unfinished_candle_rows(
        batch: list[CandleUpsertRow],
        snapshot: list[CandleUpsertRow],
        committed_or_skipped: set[int],
    ) -> None:
        """Trim a candle batch to rows that still need retry after disconnect.

        Args:
            batch: Original mutable batch to trim in place.
            snapshot: Stable batch snapshot used for index-based trimming.
            committed_or_skipped: Row indexes that no longer need retry.
        """
        retry_idx = set(range(len(snapshot))) - committed_or_skipped
        batch[:] = [snapshot[i] for i in sorted(retry_idx)]

    async def _flush_candle_batch_row_by_row(self, batch: list[CandleUpsertRow]) -> None:
        """Fallback: retry each candle individually to isolate bad rows.

        Disconnect handling: tracks **per-row** outcome via an index
        set so the trimmed ``batch`` contains exactly the rows that
        still need to be retried. Generic non-disconnect failures and
        successful commits are both marked as "no longer retry-able"
        (committed-or-skipped) so the trim only keeps the disconnect
        row. Example: row 0 succeeds, row 1 hits a generic timeout
        (logged + dropped), row 2 succeeds, row 3 disconnects →
        trimmed batch keeps ONLY row 3. A position-based ``pop`` of
        the committed prefix only would incorrectly leave the
        already-committed row 2 in the batch where it would be
        replayed through the SCD2 close-old + insert-new pipeline.
        On disconnect, raises :class:`_WriterSessionLostError` so the
        writer loop can dispose the dead session and re-open.

        Queue ``task_done`` accounting is the writer loop's job; see
        :meth:`_flush_candle_writer_batch` for the matching prefix
        acknowledgement. Doing the bookkeeping there keeps this
        helper safe to call directly from tests / ad-hoc flushes.

        PostgreSQL lock acquisition failures retain the unresolved suffix
        through the same recovery path as a disconnect. Other generic
        non-disconnect errors (statement timeout on a
        still-live session, etc.) are logged + rolled back per row
        and the failed row is dropped silently — this matches the
        legacy pre-2026-05-28 behavior here and is a known limitation
        (not introduced by the writer-recovery work). No retry policy
        distinguishes "transient drop" from "permanent drop" — naive
        per-row retries risk livelocking shutdown — so persistent
        generic failures produce repeated ERROR log lines per row but
        do not block ``queue.join``.

        Args:
            batch: List of candle rows where batch upsert failed.
                Mutated in place on disconnect: rebuilt from rows
                whose index was NOT in the committed-or-skipped set.
        """
        self._require_repository()
        had_generic_error = False
        committed_or_skipped: set[int] = set()
        snapshot = list(batch)
        for idx, row in enumerate(snapshot):
            try:
                had_generic_error = await self._flush_single_candle_row(row) or had_generic_error
            except _WriterSessionLostError:
                self._retain_unfinished_candle_rows(batch, snapshot, committed_or_skipped)
                raise
            committed_or_skipped.add(idx)
        if not had_generic_error:
            self._flush_errors["candle"] = 0

    async def _flush_tick_batch(self, batch: list[TickUpsertRow]) -> None:
        """Flush tick batch to DB (append-only, no conflict possible).

        Uses the writer task's long-lived session when present so the
        per-flush cost is just BEGIN/INSERT/COMMIT on a held connection
        instead of opening a new one through ``NullPool`` every time.
        Falls back to the repository's own-session path when called
        outside the writer loop (tests, ad-hoc flushes).

        Records flush latency and recovery on success, raises
        :class:`_WriterSessionLostError` on disconnect (delaying the batch for
        retry without loss), and records permanent batch loss on non-retryable
        errors.

        Args:
            batch: List of tick rows to persist.
        """
        if not batch:
            return
        repository = self._require_repository()
        probe = get_probe()
        t_flush_start = perf_counter_ns()
        try:
            writer_session = self._tick_writer_session
            t_upsert_start = perf_counter_ns()
            if writer_session is not None:
                await repository.upsert_ticks(batch, session=writer_session)
                probe.record("writer_upsert_call", perf_counter_ns() - t_upsert_start)
                await writer_session.commit()
            else:
                await repository.upsert_ticks(batch)
                probe.record("writer_upsert_call", perf_counter_ns() - t_upsert_start)
            t_flush_end = perf_counter_ns()
            probe.record("writer_flush_total", t_flush_end - t_flush_start)
            probe.maybe_flush()
            self._flush_errors["tick"] = 0
            self._tick_writer_backoff_s = _WRITER_RECONNECT_INITIAL_BACKOFF_S
            self._tick_writer_telemetry.sync_bounds(
                str(self._get_exchange_name()), self._tick_write_queue.maxsize
            )
            self._tick_writer_telemetry.record_flush_success(
                len(batch),
                (t_flush_end - t_flush_start) / 1_000_000.0,
                queue_depth=self._tick_write_queue.qsize(),
                flush_error_count=self._flush_errors["tick"],
            )
        except Exception as e:
            self._flush_errors["tick"] += 1
            logger.error(f"Tick batch flush failed ({len(batch)} rows): {e}")
            writer_session = self._tick_writer_session
            if writer_session is not None:
                with contextlib.suppress(Exception):
                    await writer_session.rollback()
            if _is_disconnect_error(e):
                raise _WriterSessionLostError(str(e)) from e
            self._tick_writer_telemetry.sync_bounds(
                str(self._get_exchange_name()), self._tick_write_queue.maxsize
            )
            self._tick_writer_telemetry.record_flush_drop(
                batch,
                self._resolve_tick_instrument_label,
                sqlstate=_database_sqlstate(e),
                queue_depth=self._tick_write_queue.qsize(),
            )

    async def _commit_trade_rows(self, batch: list[TradeUpsertRow]) -> None:
        """Persist and commit one trade batch or bisection partition.

        Args:
            batch: Trade rows to write in one repository statement.
        """
        repository = self._require_repository()
        writer_session = self._trade_writer_session
        if writer_session is not None:
            if self._requires_trade_integrity_worklog():
                await repository.upsert_trades(
                    batch,
                    session=writer_session,
                    enqueue_integrity_work=True,
                )
            else:
                await repository.upsert_trades(batch, session=writer_session)
            await writer_session.commit()
            return
        if self._requires_trade_integrity_worklog():
            await repository.upsert_trades(
                batch,
                enqueue_integrity_work=True,
            )
        else:
            await repository.upsert_trades(batch)

    def _requires_trade_integrity_worklog(self) -> bool:
        """Return whether this publisher writes historical trade identities."""
        return False

    async def _rollback_trade_writer_session(self) -> None:
        """Roll back the pinned trade session after a failed partition."""
        writer_session = self._trade_writer_session
        if writer_session is None:
            return
        with contextlib.suppress(Exception):
            await writer_session.rollback()

    async def _flush_trade_batch_partition(self, batch: list[TradeUpsertRow]) -> int:
        """Persist a partition and bisect only row-dependent integrity failures.

        Args:
            batch: Non-empty trade partition to persist.

        Returns:
            The number of singleton rows quarantined from this partition.

        Raises:
            _WriterSessionLostError: When the failure is transient.
            DBAPIError: When a database error is statement-shaped.
            _TradeWriterBlockedError: When an unstructured error must fail closed.
        """
        try:
            await self._commit_trade_rows(batch)
            return 0
        except Exception as exc:
            await self._rollback_trade_writer_session()
            if _is_transient_trade_write_error(exc):
                raise _WriterSessionLostError(str(exc)) from exc
            sqlstate = _database_sqlstate(exc)
            if sqlstate not in _TRADE_ROW_INTEGRITY_SQLSTATES:
                if isinstance(exc, DBAPIError):
                    raise
                raise _TradeWriterBlockedError(str(exc)) from exc
            if len(batch) == 1:
                logger.error(
                    f"Trade row quarantined: sqlstate={sqlstate}, payload={batch[0]!r}, error={exc}"
                )
                return 1
            midpoint = len(batch) // 2
            left_quarantined = await self._flush_trade_batch_partition(batch[:midpoint])
            right_quarantined = await self._flush_trade_batch_partition(batch[midpoint:])
            return left_quarantined + right_quarantined

    async def _flush_trade_batch(self, batch: list[TradeUpsertRow]) -> None:
        """Flush trades with retry, statement-block, and row-isolation taxonomy.

        Connection and serialization failures escape to the writer's
        existing retry/backoff path. Statement-shaped and unknown
        failures escape without mutating the batch. SQLSTATEs 23505,
        23514, and 23502 are bisected until each offending singleton
        can be logged with its full payload while valid partitions commit.

        Args:
            batch: List of trade rows to persist.
        """
        if not batch:
            return
        trade_probe = get_trade_probe()
        t_start = perf_counter_ns()
        try:
            quarantined_rows = await self._flush_trade_batch_partition(batch)
        except Exception as exc:
            self._flush_errors["trade"] += 1
            sqlstate = _database_sqlstate(exc) or "unavailable"
            logger.error(
                f"Trade batch flush blocked ({len(batch)} rows, sqlstate={sqlstate}): {exc}"
            )
            raise
        if quarantined_rows == 0:
            self._flush_errors["trade"] = 0
        else:
            self._flush_errors["trade"] += quarantined_rows
        trade_probe.record("writer_upsert_call", perf_counter_ns() - t_start)

    async def _symbol_aliases_loop(self) -> None:
        """Listen for system messages and handle cache invalidation."""
        if not self.subscriber:
            logger.error("MarketDataPublisherService: No subscriber for system messages listener")
            return
        exchange = self._get_exchange_name()
        logger.info(f"{exchange}_feed_publisher: Starting system messages listener")
        try:
            while self.running:
                try:
                    async with asyncio.timeout(1.0):
                        topic, payload = await self.subscriber.recv_multipart()
                    if topic == "system.symbol_aliases":
                        logger.info(
                            f"{exchange}_feed_publisher: Received symbol_aliases update, "
                            "refreshing cache"
                        )
                        self._invalidate_symbol_cache()
                    elif topic == "system.settings":
                        await self._handle_settings_update(payload, exchange)
                except TimeoutError:
                    continue
                except Exception as e:
                    logger.error(f"{exchange}_feed_publisher system messages listener error: {e}")
                    await asyncio.sleep(1)
        except Exception as e:
            logger.error(f"{exchange}_feed_publisher system messages loop crashed: {e}")

    async def _feed_health_flush_loop(self) -> None:
        """Periodically persist the exchange client's feed-health snapshot.

        Runs every :data:`_FEED_HEALTH_FLUSH_INTERVAL_S` while the
        publisher is running, snapshotting the in-memory subscription
        tracker and upserting its current state into the
        ``instrument_feed_health`` table so operators can query it after
        the fact. The loop is fully defensive: a flush failure is logged
        and the loop continues — feed-health persistence never crashes
        the publisher hot path.

        Args:
            None.

        Returns:
            None.
        """
        exchange = self._get_exchange_name()
        logger.info(f"{exchange}_feed_publisher: Starting feed-health flush loop")
        while self.running:
            await asyncio.sleep(_FEED_HEALTH_FLUSH_INTERVAL_S)
            if not self.running:
                break
            await self._flush_feed_health()

    async def _flush_feed_health(self) -> None:
        """Snapshot the tracker and upsert its wall-clock current state.

        Wrapped in a broad try/except: any failure (no client / no repo /
        DB error) is logged and swallowed so the flush loop survives and
        the publisher hot path is never affected. Repeated failures count
        as flush errors until the next success, which turns the heartbeat
        WARNING: a frozen table would otherwise go unnoticed.

        Args:
            None.

        Returns:
            None.
        """
        try:
            client = self._exchange_client
            repository = self.repository
            if client is None or repository is None:
                return
            snapshot = client.subscription_health_snapshot()
            if not snapshot:
                return
            try:
                await self._after_feed_health_snapshot(snapshot)
            except Exception as exc:
                logger.error(
                    f"{self._get_exchange_name()}_feed_publisher: feed-health hook failed: {exc}"
                )
            rows = self._build_feed_health_rows(snapshot)
            await repository.upsert_instrument_feed_health(rows)
            self._feed_health_flush_failures = 0
            self._flush_errors["feed_health"] = 0
        except Exception as exc:
            self._feed_health_flush_failures += 1
            if self._feed_health_flush_failures >= _FEED_HEALTH_FLUSH_ALERT_AFTER:
                self._flush_errors["feed_health"] = self._feed_health_flush_failures
            logger.error(
                f"{self._get_exchange_name()}_feed_publisher: feed-health flush failed: {exc}"
            )

    async def _after_feed_health_snapshot(
        self, snapshot: dict[tuple[str, str], _SymbolEntry]
    ) -> None:
        """Handle a feed-health snapshot before it is persisted.

        The base implementation is an awaitable no-op so subclasses can
        override the hook with asynchronous persistence or rebroadcast work
        while callers use one consistent await site.

        Args:
            snapshot: Point-in-time subscription-health entries.

        Returns:
            None.
        """
        await asyncio.sleep(0)

    def _build_feed_health_rows(
        self, snapshot: dict[tuple[str, str], _SymbolEntry]
    ) -> list[InstrumentFeedHealthUpsertRow]:
        """Convert a tracker snapshot to wall-clock upsert rows.

        The tracker stores ``requested_at`` / ``confirmed_at`` /
        ``last_seen_data_at`` as :func:`time.monotonic` values, which are
        meaningless as persisted timestamps. A single ``wall_now`` /
        ``mono_now`` pair is captured once per flush so every monotonic
        value ``m`` maps to the same reference instant via
        ``wall_now - timedelta(seconds=(mono_now - m))``; ``None`` stays
        ``None``.

        Args:
            snapshot: Mapping from ``(channel, symbol)`` to the tracker's
                copied entry objects.

        Returns:
            One :class:`InstrumentFeedHealthUpsertRow` per snapshot entry,
            tagged with this coordinator and exchange.
        """
        wall_now = datetime.now(UTC)
        mono_now = monotonic()
        coordinator = f"coord-{self.settings.coordinator_instance_id}"
        exchange = self._get_exchange_name()
        rows: list[InstrumentFeedHealthUpsertRow] = []
        for entry in snapshot.values():
            rows.append(
                InstrumentFeedHealthUpsertRow(
                    coordinator=coordinator,
                    exchange=exchange,
                    channel=entry.channel,
                    symbol=entry.symbol,
                    status=entry.status,
                    requested_at=self._monotonic_to_wall(entry.requested_at, wall_now, mono_now),
                    confirmed_at=self._monotonic_to_wall_optional(
                        entry.confirmed_at, wall_now, mono_now
                    ),
                    last_seen_data_at=self._monotonic_to_wall_optional(
                        entry.last_seen_data_at, wall_now, mono_now
                    ),
                    last_error=entry.last_error,
                    retry_count=entry.retry_count,
                    snapshot_at=wall_now,
                )
            )
        return rows

    @staticmethod
    def _monotonic_to_wall(value: float, wall_now: datetime, mono_now: float) -> datetime:
        """Convert one monotonic value to wall-clock against a flush reference.

        Args:
            value: A :func:`time.monotonic` reading captured by the
                tracker.
            wall_now: Wall-clock instant captured once per flush.
            mono_now: Monotonic reading captured at the same flush instant
                as ``wall_now``.

        Returns:
            The wall-clock instant corresponding to ``value``.
        """
        return wall_now - timedelta(seconds=(mono_now - value))

    @classmethod
    def _monotonic_to_wall_optional(
        cls, value: float | None, wall_now: datetime, mono_now: float
    ) -> datetime | None:
        """Convert an optional monotonic value, preserving ``None``.

        Args:
            value: A :func:`time.monotonic` reading or ``None``.
            wall_now: Wall-clock instant captured once per flush.
            mono_now: Monotonic reading captured at the same flush instant
                as ``wall_now``.

        Returns:
            The wall-clock instant for ``value``, or ``None`` when
            ``value`` is ``None``.
        """
        if value is None:
            return None
        return cls._monotonic_to_wall(value, wall_now, mono_now)

    async def _handle_settings_update(self, payload: bytes, exchange: str) -> None:
        """Re-read a setting that was changed or deleted elsewhere in the system.

        Args:
            payload: Raw bytes containing the settings change data.
            exchange: Exchange name for logging context.
        """
        try:
            envelope = SettingChangedData.from_json(payload.decode("utf-8"))
            settings_service = SettingsService.get_instance()
            if settings_service:
                await settings_service.refresh_key(envelope.key)
                logger.info(
                    f"{exchange}_feed_publisher: Setting {envelope.key} refreshed via ZMQ event"
                )
        except Exception as e:
            logger.error(f"{exchange}_feed_publisher: Error handling settings update: {e}")

    def get_status(self) -> dict[str, Any]:
        """Return the current status of the publisher service.

        Returns:
            Dictionary containing running state, symbols, endpoint, and metrics.
        """
        return {
            "running": self.running,
            "symbols": self.symbols,
            "broker_endpoint": self.pub_endpoint,
            "heartbeat_seq": self.heartbeat_seq,
            "exchange": self._get_exchange_name(),
            "flush_errors": dict(self._flush_errors),
            "candle_rows_lost": self._candle_rows_lost,
            "tick_writer": self._tick_writer_snapshot(),
        }
