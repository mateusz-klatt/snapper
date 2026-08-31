"""PortfolioPnlSnapshotter — async Phase-5B equity/drawdown sample writer.

Owns ONE :class:`Repository` for its lifetime and mirrors
:class:`DbStatsSnapshotter` exactly: an interruptible pre-sleep loop, an
``app.state`` pre-init contract, a disabled mode that constructs but parks, and a
symmetric reverse-order stop. Single-writer safety comes from the instance-0
lifespan gate plus the sample DAL's per-scope advisory lock.

Per tick the snapshotter discovers every scope that already holds an ACTIVE USD
live activation anchor (decision R7 — it NEVER creates one), resolves the scope's
expected SPOT venue set (active wallet credentials minus paper minus futures-class
venues minus credentials excluded by the shared executor topology, decision R11),
and for each scope:

  1. reads the durable progress (the last active sample);
  2. runs the EXISTING 5A series engine over the finalized catch-up window in
     budget-bounded chunks (decision D1/R5), passing the in-memory baseline
     watermark map so the engine reports the late-fill boundary (R3);
  3. loads the temporal observation basket and the crypto→USD price evidence;
  4. hands the pure planner every typed input and persists its rows through
     :meth:`Repository.record_portfolio_pnl_samples`;
  5. recomputes-forward and supersedes any minute a late fill invalidated (D9),
     and self-heals retryable ``incomplete`` minutes inside the 15-minute
     lookback (D10).

Every scope is isolated: one scope's failure logs at most once per failing streak
and never aborts the tick, and a work-budget overflow subdivides the chunk instead
of crash-looping.

The full basket prices off the crypto→USD plane, the USD identity AND the fiat
forex plane (walutomat EUR-PLN and any fiat leg), and the position/cash partition
uses the temporal, spec-proven spot inventory active AT EACH minute. The durable
cold-start baseline is each sample's persisted per-exchange watermark map, so a
restart neither rewrites history nor misses a late fill that landed during
downtime. Every correction (late fill or self-heal) recomputes forward from the
earliest affected minute through the tip under an optimistic supersede CAS, and a
batch conflict or a lost CAS leaves the durable progress untouched for a clean
retry next tick.

Correction-flow limitation (D2): 5B v1 does NOT detect a corrected mark candle —
a finalized 1m close a venue later revises. An already-``complete`` persisted
sample is revisited only by a late-fill recompute-forward (driven by the 5A
engine's earliest-affected-minute boundary) or by a bounded, retryable
``incomplete`` self-heal; a silent candle restatement alone triggers neither, so
that historical row is not rewritten. This is safe because the served P&L curve is
recomputed on read from current evidence, never from these persisted rows.

Configuration: ``PNL_SNAPSHOTTER_INTERVAL_SECONDS`` (default 60) and
``PNL_SNAPSHOTTER_ENABLED`` (default false — DISABLED so a production rollout is an
explicit operator flip). Read directly from ``os.environ.get(...)``.
"""

import asyncio
import contextlib
import hashlib
import json
import logging
import os
from collections import Counter
from collections import deque
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import fields
from dataclasses import is_dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import cast
from uuid import uuid7

from snapper.application.portfolio.basket_valuation import CryptoUsdCandle
from snapper.application.portfolio.basket_valuation import PositionInventoryEntry
from snapper.application.portfolio.basket_valuation import ValuationEvidence
from snapper.application.portfolio.fx_conversion_shadow import FxShadowPinContext
from snapper.application.portfolio.fx_conversion_shadow import activate_fx_shadow_context
from snapper.application.portfolio.pnl_snapshot_planner import SELF_HEAL_LOOKBACK
from snapper.application.portfolio.pnl_snapshot_planner import ChunkPlan
from snapper.application.portfolio.pnl_snapshot_planner import ChunkWindow
from snapper.application.portfolio.pnl_snapshot_planner import MinuteInputs
from snapper.application.portfolio.pnl_snapshot_planner import PlannedSample
from snapper.application.portfolio.pnl_snapshot_planner import PositionVersion
from snapper.application.portfolio.pnl_snapshot_planner import SelfHealCandidate
from snapper.application.portfolio.pnl_snapshot_planner import WithheldMinute
from snapper.application.portfolio.pnl_snapshot_planner import plan_catchup_chunks
from snapper.application.portfolio.pnl_snapshot_planner import plan_catchup_window
from snapper.application.portfolio.pnl_snapshot_planner import plan_chunk_samples
from snapper.application.portfolio.pnl_snapshot_planner import plan_late_fill_recompute
from snapper.application.portfolio.pnl_snapshot_planner import plan_self_heal_minutes
from snapper.application.portfolio.pnl_snapshotter_config import ENABLED_ENV_VAR
from snapper.application.portfolio.pnl_snapshotter_config import FX_SHADOW_PINNING_ENV_VAR
from snapper.application.portfolio.pnl_snapshotter_config import INTERVAL_ENV_VAR
from snapper.application.portfolio.pnl_snapshotter_config import resolve_enabled
from snapper.application.portfolio.pnl_snapshotter_config import resolve_interval
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_MAX_WORK_UNITS
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReadPolicy
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayMetadata
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayOptions
from snapper.application.portfolio.pnl_timeline_service import PnlTimelineWorkBudgetError
from snapper.application.portfolio.pnl_timeline_service import PnlWalletSeriesResult
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.application.portfolio.pnl_timeline_service import (
    capture_wallet_pnl_series_read_evidence,
)
from snapper.application.portfolio.pnl_timeline_service import captured_fill_gap_reason
from snapper.application.portfolio.pnl_timeline_service import load_basket_fiat_evidence
from snapper.application.portfolio.pnl_timeline_service import (
    revalidate_wallet_pnl_series_read_evidence,
)
from snapper.application.process_manager.executor_topology import MINT_WALLET_PIN_SETTING_KEY
from snapper.application.process_manager.executor_topology import ExecutorCredentialDisposition
from snapper.application.process_manager.executor_topology import ExecutorTopology
from snapper.application.process_manager.executor_topology import resolve_executor_topology
from snapper.application.services.settings import SettingsService
from snapper.core.json_types import JsonValue
from snapper.data.repository import PnlScopePassLock
from snapper.data.repository import PnlScopeSealRequest
from snapper.data.repository import PortfolioPnlSampleConflictError
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import Repository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION
from snapper.data.repository_types import PortfolioPnlAnchorRow
from snapper.data.repository_types import PortfolioPnlSampleRow
from snapper.data.repository_types import VenueAccountObservationAttemptRow
from snapper.data.repository_types import WalletCredentialRow
from snapper.infrastructure.exchanges.reconciliation_policy import get_reconciliation_method_policy

logger = logging.getLogger(__name__)

_LIVE_MODE: Final = "live"
_USD: Final[str] = "USD"
_FUTURES_POSITION_METHOD: Final[str] = "futures_position"
_PAPER_CREDENTIAL_TYPE: Final[str] = "paper"
_SCOPE_SKIP_MINT_IDENTITY: Final[str] = "mint_identity_executor_topology"
_SCOPE_SKIP_NO_ANCHOR: Final[str] = "no_active_usd_anchor"
_SCOPE_SKIP_NO_SPOT_VENUES: Final[str] = "no_spot_venues"
_MINUTE: Final[timedelta] = timedelta(minutes=1)
_POOL_KEY_ESTIMATE: Final[int] = 1
_RELEASE_ATTEMPTS: Final[int] = 3
_RELEASE_ATTEMPT_TIMEOUT_S: Final[float] = 30.0
_RELEASE_CANCEL_GRACE_S: Final[float] = 5.0
_LATENESS_WINDOW: Final[timedelta] = timedelta(minutes=10)
"""Freshness bound of the sealed horizon ``H = floor(pass_as_of) - window``.

Every planned write, the seal's verification recompute, and the durable
cursor advance cover ONLY minutes at or below ``H`` (reviewer-required):
minutes above ``H`` are never declared recovered, so the constant stream of
ordinary tail ingest cannot collide with the seal's journal window, and a
restatement landing in the tail is guaranteed to be inspected when the
closing band ``(sealed_through, H']`` of a later pass reaches it. The
constant is a FRESHNESS bound, never a correctness heuristic — the journal
below ``H`` has no age filter of any kind. The pinned invariant
``FINALIZATION_LAG < _LATENESS_WINDOW <= SELF_HEAL_LOOKBACK`` keeps sealed
minutes finalized on entry and still inside the self-heal window on exit.
Durable samples therefore trail live time by up to ten minutes; the P&L
timeline the operator watches is served by the LIVE read path and is
unaffected.
"""
"""Chunk-sizing pool estimate; the work-budget split is the true safety net."""

_FAILURE_MESSAGES: Final[dict[str, str]] = {
    "sample_failed": "PortfolioPnlSnapshotter: wallet %s sample failed; continuing",
    "supersede_cas": "PortfolioPnlSnapshotter: wallet %s supersede CAS lost at %s; retrying next tick",
    "recompute_insert": (
        "PortfolioPnlSnapshotter: wallet %s recompute-insert conflicts at %s; retrying next tick"
    ),
    "catchup_conflict": (
        "PortfolioPnlSnapshotter: wallet %s catch-up conflicts at %s; not advancing baseline"
    ),
    "recompute_hole": (
        "PortfolioPnlSnapshotter: wallet %s recompute cannot cover %s chunk minute(s) "
        "from %s; aborting fail-closed before any restamp"
    ),
    "recompute_intent_unavailable": (
        "PortfolioPnlSnapshotter: wallet %s has no settings service for the durable "
        "recompute intent; refusing to apply fail-closed"
    ),
    "recompute_revalidation": (
        "PortfolioPnlSnapshotter: wallet %s fill-gap verdict flipped between capture "
        "and apply; keeping the recompute intent standing"
    ),
    "scope_pass_busy": (
        "PortfolioPnlSnapshotter: wallet %s whole-pass fence is held elsewhere; "
        "skipping the scope fail-closed"
    ),
    "catchup_grid": (
        "PortfolioPnlSnapshotter: wallet %s catch-up series output violates the chunk "
        "grid at %s minute(s) from %s; aborting the scope fail-closed"
    ),
    "catchup_hole": (
        "PortfolioPnlSnapshotter: wallet %s catch-up plan cannot cover %s chunk "
        "minute(s) from %s; writing nothing fail-closed"
    ),
    "output_revalidation": (
        "PortfolioPnlSnapshotter: wallet %s staged engine output diverged on the "
        "fresh verification run from %s; keeping the recompute intent standing"
    ),
    "evidence_journal": (
        "PortfolioPnlSnapshotter: wallet %s evidence journal recorded mutations "
        "inside the sealed window; intent folded to %s"
    ),
    "intent_generation": (
        "PortfolioPnlSnapshotter: wallet %s durable intent carries another "
        "writer's generation; leaving it standing and refusing the seal"
    ),
    "topology_revalidation": (
        "PortfolioPnlSnapshotter: wallet %s venue topology changed during the pass; "
        "keeping the recompute intent standing"
    ),
    "cursor_regression": (
        "PortfolioPnlSnapshotter: wallet %s pass horizon sits BELOW the sealed "
        "cursor (host clock regression?); refusing the seal without rewinding"
    ),
}
"""Per-failure-class log-once message templates (B4/C2): the first ``%s`` is the
wallet, the second (conflict classes only) the offending minute(s);
``recompute_hole`` carries the blocking count and the earliest blocked minute."""


class _RawGridViolationError(Exception):
    """A series result whose raw point sequence breaks the chunk grid contract.

    Raised at COMPUTE time on the catch-up path, before anything is held for
    writing: the planner range-filters points, so an out-of-window extra or a
    reordered sequence would otherwise vanish silently while the surviving
    rows commit — and the planner chains the causal peak in input order, so a
    reordered grid would persist wrong drawdowns (reviewer-caught; the
    recompute path blocks the same shapes through its preflight guard).
    """

    def __init__(self, violations: Sequence[datetime]) -> None:
        """Carry the offending minutes for the caller's log-once alarm."""
        super().__init__("catch-up series output violates the chunk grid")
        self.violations = list(violations)


def _chunk_grid(chunk: ChunkWindow) -> set[datetime]:
    """Return the inclusive minute grid one chunk is expected to cover."""
    grid: set[datetime] = set()
    cursor = chunk.start
    while cursor <= chunk.end:
        grid.add(cursor)
        cursor += _MINUTE
    return grid


def _raw_sequence_violations(
    chunk: ChunkWindow,
    raw_minutes: Sequence[datetime],
) -> list[datetime]:
    """Return raw series point times that break the chunk's grid contract.

    A point is a violation when it lies off the chunk's inclusive minute grid
    (out-of-window or sub-minute), breaks the strictly ascending order the
    planner's causal-peak chaining depends on, or is MISSING from the raw
    sequence entirely: the planner only sees the points it is handed, so a
    sparse raw sequence (m1, m3 without m2) would plan and write around the
    absent minute and advance the baseline past a permanent row-less hole
    (reviewer-reproduced on the catch-up path, where no post-plan
    neither-set check exists). Shared by BOTH writer paths: the recompute
    preflight folds these into its blocking set before planning, and the
    catch-up compute refuses the whole scope on any hit.
    """
    grid = _chunk_grid(chunk)
    violations: set[datetime] = set()
    seen: set[datetime] = set()
    previous: datetime | None = None
    for raw_minute in raw_minutes:
        if raw_minute not in grid:
            violations.add(raw_minute)
        if previous is not None and raw_minute <= previous:
            violations.add(raw_minute)
        seen.add(raw_minute)
        previous = raw_minute
    for grid_minute in grid:
        if grid_minute not in seen:
            violations.add(grid_minute)
    return sorted(violations)


def _blocking_recompute_holes(
    chunk: ChunkWindow,
    planned_minutes: Sequence[datetime],
    withheld: Sequence[WithheldMinute],
    raw_minutes: Sequence[datetime],
) -> list[datetime]:
    """Return the minutes that forbid mutating one recomputed chunk (fail-closed).

    The recompute path is the only writer that can revisit a row-less interior
    minute, so a chunk it cannot fully account for must not be restamped at all:
    letting later minutes commit would advance the tip past the hole and, once
    the tip carries the current calc version, kill the ``stale_version``
    auto-recovery path forever — the 2026-08-26 silent second skip of the
    713-minute band. A chunk is mutable only when its plan values EVERY minute
    of the inclusive grid exactly once: ANY withheld minute blocks, a
    duplicated planned minute blocks, a planned minute OFF the expected minute
    grid (a sub-minute or out-of-window point) blocks, and a grid minute in
    neither set blocks.

    Blocking on every withheld minute is the deliberate post-incident doctrine
    (joint reviewer requirement): a transiently untrusted verdict must never
    autonomously retract persisted money rows (the original 713-retraction
    band) nor silently skip row-less ones (its second recurrence). The cost is
    accepted and visible — a DURABLE basis change, or a minute no float can
    express, now halts the scope with an alarm naming the causes instead of
    mutating history, and the halt is retryable every tick.

    ``raw_minutes`` are the series result's OWN point times, checked before
    the planner's range filter can silently discard an out-of-window point
    (reviewer-caught): an engine emitting a point outside the window is
    anomalous output, and dropping it on the floor would let the rest of the
    chunk write as if nothing were wrong. The raw sequence must also be
    STRICTLY ascending — the planner chains the causal peak in input order,
    so a reordered or duplicated raw point corrupts every later minute's
    drawdown even when the set of minutes is right.

    Args:
        chunk: The inclusive recompute chunk window.
        planned_minutes: Every planned sample's minute, duplicates preserved.
        withheld: Every minute the chunk's plan withheld.
        raw_minutes: Every point time the series result itself carries.

    Returns:
        The blocking minutes in ascending order; empty when the chunk is safe.
    """
    grid = _chunk_grid(chunk)
    planned_counts = Counter(planned_minutes)
    withheld_minutes = {minute.point_time for minute in withheld}
    blocking = set(withheld_minutes)
    blocking.update(_raw_sequence_violations(chunk, raw_minutes))
    for planned_minute, count in planned_counts.items():
        if count > 1 or planned_minute not in grid:
            blocking.add(planned_minute)
    for grid_minute in grid:
        if grid_minute not in planned_counts and grid_minute not in withheld_minutes:
            blocking.add(grid_minute)
    return sorted(blocking)


def is_futures_class_exchange(exchange: str) -> bool:
    """Return whether an exchange is a FUTURES-class venue (decision R11).

    The single, documented futures signal: the exchange's registered concrete
    reconciliation adapter proves ``futures_position`` as its structural default
    (only ``kraken_futures`` does). This reads the authoritative venue-capability
    registry rather than matching an exchange-name list, so a new futures venue is
    excluded the moment its adapter is registered.

    Args:
        exchange: Canonical exchange identifier.

    Returns:
        Whether the exchange values as futures and is excluded from the spot scope.
    """
    return get_reconciliation_method_policy(exchange).structural_default == _FUTURES_POSITION_METHOD


def resolve_spot_venues(
    credentials: Sequence[WalletCredentialRow],
    topology: ExecutorTopology,
) -> dict[str, frozenset[str]]:
    """Group active credentials into each wallet's expected SPOT venue set (R11).

    A credential contributes its exchange to its wallet's denominator only when it
    is neither a paper credential nor a futures-class venue and the shared executor
    topology says its order executor runs. A wallet whose every credential is
    unsupported or executor-excluded resolves to an empty set. The venue account
    observer runs inside that executor, so an executor-less wallet can never emit a
    ``venue_account_observations`` row. Leaving such a venue in the denominator
    would therefore make every minute fail ``basket_missing_venue`` forever.

    Args:
        credentials: Active wallet credential rows at the tick horizon.
        topology: Shared executor topology resolved from the same catalogue.

    Returns:
        Every seen wallet mapped to its (possibly empty) spot venue set.
    """
    grouped: dict[str, set[str]] = {}
    for credential in credentials:
        wallet = credential["wallet_public_id"]
        grouped.setdefault(wallet, set())
        if not _is_spot_credential(credential):
            continue
        if (
            topology.disposition_for(credential)
            == ExecutorCredentialDisposition.MINT_WALLET_EXCLUDED
        ):
            continue
        grouped[wallet].add(credential["exchange"])
    return {wallet: frozenset(venues) for wallet, venues in grouped.items()}


def _is_spot_credential(credential: WalletCredentialRow) -> bool:
    """Return whether a credential contributes a spot valuation venue."""
    if credential["credential_type"] == _PAPER_CREDENTIAL_TYPE:
        return False
    return not is_futures_class_exchange(credential["exchange"])


def _mint_excluded_spot_wallets(
    credentials: Sequence[WalletCredentialRow], topology: ExecutorTopology
) -> frozenset[str]:
    """Return wallets whose otherwise-spot credential topology excludes."""
    return frozenset(
        credential["wallet_public_id"]
        for credential in credentials
        if _is_spot_credential(credential)
        and topology.disposition_for(credential)
        == ExecutorCredentialDisposition.MINT_WALLET_EXCLUDED
    )


@dataclass(frozen=True, slots=True)
class _ScopeContext:
    """The immutable per-scope binding one tick threads through its helpers.

    ``pinned_replay_options`` carries the scope's single materialized anchor and
    execution-prefix evidence, captured in ``_build_scope_context`` BEFORE any
    write. Every chunk's series build reuses the same nested evidence object, so
    all chunks of one tick fold one prefix instead of each loading its own —
    the cross-chunk current-prefix seam behind the 2026-08-26 713-retraction
    incident. The binding lives and dies with this tick's scope: it is never
    cached across ticks.
    """

    wallet_public_id: str
    scope: PortfolioPnlSampleScope
    query: PortfolioPnlSampleQuery
    t0: datetime
    expected_venues: frozenset[str]
    as_of: datetime
    last_minute: datetime | None
    durable_baseline: dict[str, int]
    stale_version: bool
    pinned_replay_options: PnlSeriesReplayOptions
    sealed_horizon: datetime
    journal_floor_pre: int
    pass_lock: PnlScopePassLock


@dataclass(frozen=True, slots=True)
class _StagedRecomputeChunk:
    """One preflighted recompute chunk: its window, series result, and plan."""

    chunk: ChunkWindow
    result: PnlWalletSeriesResult
    plan: ChunkPlan


@dataclass(frozen=True, slots=True)
class _Catchup:
    """One tick's held catch-up engine runs and their advanced watermark."""

    chunks: list[tuple[ChunkWindow, PnlWalletSeriesResult]]
    metadata: PnlSeriesReplayMetadata | None


@dataclass(frozen=True, slots=True)
class _FencedScopeInputs:
    """Every valuation-affecting mutable input, minted AFTER the fence is held.

    The pass horizon and the venue topology are pass inputs, not configuration
    (reviewer-rejected counterexample: a contender that froze them before the
    fence could, after acquiring it behind a sibling's corrected pass, CAS the
    sibling's fresher SCD2 truth back down to its own stale horizon). Minting
    them under the fence makes every acquired pass read strictly-latest
    durable truth, and the seal re-derives them to catch a mid-pass change.
    """

    pass_as_of: datetime
    expected_venues: frozenset[str]
    mint_identity_excluded: bool
    journal_floor_pre: int
    pass_lock: PnlScopePassLock


def _canonical_points(value: object) -> object:
    """Reduce one engine output object to a deterministic JSON-serializable shape.

    Dataclasses become name-keyed mappings, mappings become key-sorted pair
    lists (keys stringified via ``repr`` so tuple keys stay distinct), and
    sequences keep their order. Datetimes serialize to ISO strings; anything
    else that is not a JSON primitive falls back to ``repr``, so an
    unexpected type changes the digest rather than crashing the seal.
    """
    if is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: _canonical_points(getattr(value, field.name)) for field in fields(value)
        }
    if isinstance(value, Mapping):
        return sorted((repr(key), _canonical_points(item)) for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return [_canonical_points(item) for item in value]
    if isinstance(value, datetime):
        return value.isoformat()
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return repr(value)


def _points_digest(result: PnlWalletSeriesResult) -> str:
    """Digest one staged chunk's full engine output deterministically.

    The canonical SHA-256 over ``result.points`` is the pass's OUTPUT
    generation (reviewer-approved D1): the seal re-runs the engine over the
    same window at a fresh monotonic horizon and refuses the clear on any
    difference, which folds every upstream engine input - lineage,
    accruals, refs, mark candles, timeline FX - into the proof without
    instrumenting the engine. Point order is preserved (the raw-grid guard
    already pins it strictly ascending), numbers serialize through JSON
    repr, and a semantically equivalent input change that leaves the
    output identical passes BY DESIGN.
    """
    payload = json.dumps(
        _canonical_points(list(result.points)),
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


class PortfolioPnlSnapshotter:
    """Async Phase-5B equity/drawdown sample writer with disabled-mode support."""

    def __init__(
        self,
        *,
        repo: Repository | None,
        interval_seconds: int | None = None,
        disabled: bool | None = None,
        clock: Callable[[], datetime] | None = None,
        settings_service: SettingsService | None = None,
    ) -> None:
        """Wire dependencies.

        Args:
            repo: Async :class:`Repository`. ``None`` when parked in disabled mode.
            interval_seconds: Loop period. ``None`` reads
                ``PNL_SNAPSHOTTER_INTERVAL_SECONDS`` (default 60).
            disabled: Disable override; ``None`` reads ``PNL_SNAPSHOTTER_ENABLED``
                (default disabled).
            clock: Injectable UTC ``now`` for deterministic tests.
            settings_service: Runtime settings reader used for a fresh mint pin
                lookup on every tick. ``None`` means no declared exclusion.
        """
        if interval_seconds is None:
            interval_seconds = resolve_interval(os.environ.get(INTERVAL_ENV_VAR))
        if disabled is None:
            disabled = not resolve_enabled(os.environ.get(ENABLED_ENV_VAR))
        self._repo = repo if not disabled else None
        self._interval_seconds = interval_seconds
        self._disabled = disabled
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._settings_service = settings_service
        self._stopping = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None
        self._session_id = str(uuid7())
        self._sequence = 0
        self._baselines: dict[str, dict[str, int]] = {}
        self._unsupported_logged: set[str] = set()
        self._mint_identity_logged: set[str] = set()
        self._no_anchor_logged: set[str] = set()
        self._failure_logged: set[tuple[str, str]] = set()
        self._self_heal_logged: dict[str, tuple[datetime, tuple[str, ...]]] = {}
        self._withheld_logged: dict[str, tuple[datetime, tuple[str, ...]]] = {}
        self._recompute_withheld_logged: dict[str, tuple[datetime, tuple[str, ...]]] = {}
        self._recompute_withheld: list[WithheldMinute] = []
        self._recompute_intent_pass: dict[str, str] = {}
        self._pass_staged: list[tuple[ChunkWindow, str]] = []
        self._pass_baseline: dict[str, int] = {}
        self._release_tasks: set[asyncio.Task[None]] = set()
        self._fx_shadow_pinning_enabled = resolve_enabled(os.environ.get(FX_SHADOW_PINNING_ENV_VAR))
        self._fx_shadow_context: FxShadowPinContext | None = None

    @property
    def disabled(self) -> bool:
        """Return whether the snapshotter is parked in disabled mode.

        Returns:
            ``True`` iff the loop is skipped because the feature is not enabled.
        """
        return self._disabled

    @property
    def interval_seconds(self) -> int:
        """Return the configured loop period in seconds.

        Returns:
            Seconds the loop sleeps between ticks.
        """
        return self._interval_seconds

    async def start(self) -> None:
        """Spawn the tick loop. No-op in disabled mode."""
        if self._disabled or self._repo is None:
            logger.info(
                "PortfolioPnlSnapshotter: disabled (PNL_SNAPSHOTTER_ENABLED not set); skipping start"
            )
            await asyncio.sleep(0)
            return
        self._stopping.clear()
        self._loop_task = asyncio.create_task(self._loop())
        await asyncio.sleep(0)

    async def stop(self) -> None:
        """Signal the loop to exit, cancel + await its task, drain releases.

        The fence-release ladders run in their own shielded tasks, so a
        stopping loop must WAIT for them (reviewer-caught): tearing the loop
        down while a ladder is mid-cleanup would strand the held lock with
        nobody left to retry. The drain is bounded by the same per-attempt
        timeout the ladder uses; a ladder that cannot finish inside it is
        logged critically and abandoned to session-death release.
        """
        self._stopping.set()
        task = self._loop_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._loop_task = None
        pending = [release for release in self._release_tasks if not release.done()]
        if pending:
            done, still_pending = await asyncio.wait(
                pending, timeout=_RELEASE_ATTEMPT_TIMEOUT_S * _RELEASE_ATTEMPTS
            )
            del done
            if still_pending:
                logger.critical(
                    "PortfolioPnlSnapshotter: %s fence release(s) did not finish "
                    "before stop; the fences hold until session death",
                    len(still_pending),
                )

    async def _loop(self) -> None:
        """Sleep then tick; repeat until cancelled.

        Pre-sleep on every iteration so an ephemeral test app that lives shorter
        than ``interval_seconds`` never pays for a tick. A defensive ``try/except``
        keeps the loop alive across unexpected exceptions.
        """
        while not self._stopping.is_set():
            try:
                await asyncio.wait_for(self._stopping.wait(), timeout=self._interval_seconds)
                return
            except TimeoutError:
                pass
            if self._stopping.is_set():
                return
            try:
                await self._tick_once()
            except Exception:
                logger.exception("PortfolioPnlSnapshotter._tick_once raised; continuing")

    async def _tick_once(self) -> None:
        """Discover every USD-anchored scope and sample it under failure isolation."""
        repo = self._repo
        if repo is None:
            raise RuntimeError("PortfolioPnlSnapshotter._tick_once called in disabled mode")
        as_of = self._clock()
        self._fx_shadow_context = (
            FxShadowPinContext(calculation_version=PNL_SAMPLE_CALC_VERSION, evaluations=[])
            if self._fx_shadow_pinning_enabled
            else None
        )
        try:
            with activate_fx_shadow_context(self._fx_shadow_context):
                await self._tick_valuation(repo, as_of)
        finally:
            context = self._fx_shadow_context
            self._fx_shadow_context = None
            if context is not None:
                await context.flush_bounded(repo)

    async def _tick_valuation(self, repo: Repository, as_of: datetime) -> None:
        """Enumerate candidate wallets and sample each under failure isolation.

        The tick-level discovery here serves ONLY enumeration and log hygiene.
        Every valuation-affecting input — the pass horizon, the credentials,
        the mint pin, the venue topology — is re-minted per wallet AFTER its
        fence is acquired (reviewer-rejected counterexample: a tick-frozen
        ``as_of`` forwarded into the SCD2 reads let a delayed contender
        recompute a sibling's fresher rows back down to its stale horizon).
        """
        credentials = await repo.list_active_wallet_credentials(as_of)
        raw_pin = await self._read_mint_wallet_pin(strict=False)
        topology = await resolve_executor_topology(
            repo, credentials, raw_pin, self._clock, strict=True
        )
        venues_by_wallet = resolve_spot_venues(credentials, topology)
        anchored = await repo.list_portfolio_pnl_anchored_wallets(_LIVE_MODE, _USD, as_of)
        candidate_wallets = set(venues_by_wallet) | set(anchored)
        self._prune_absent_scopes(candidate_wallets)
        failures = 0
        for wallet in sorted(candidate_wallets):
            try:
                conflicted = await self._process_wallet(repo, wallet)
            except Exception:
                failures += 1
                self._log_class(wallet, "sample_failed", is_exception=True)
                continue
            if conflicted:
                failures += 1
            else:
                self._reset_scope_logs(wallet)
        if failures:
            logger.warning(
                "PortfolioPnlSnapshotter: %s scope(s) failed this tick; continuing", failures
            )

    async def _read_mint_wallet_pin(self, *, strict: bool) -> JsonValue:
        """Read the current mint pin directly from storage.

        ``strict`` decides what a FAILED read means, and the two callers
        genuinely differ (candidate-8 HIGH). Tick enumeration reads the pin
        only to decide which wallets to visit, and its candidate set is a
        union with the durably anchored scopes, so failing open there costs
        at most an extra visit. The FENCED derivation reads it to decide
        which venues a valuation must cover, and failing open there resolves
        to an unrestricted topology whose output the pass would then SEAL —
        permanently, under a topology nobody decided, with no journal event
        to re-arm it once the database recovers.

        The strict path deliberately does not swallow the failure into an
        empty pin either: an empty pin short-circuits the resolver before
        any guarded branch, so returning it would defeat ``strict=True``
        downstream without ever raising.

        Args:
            strict: Raise on a failed read instead of resolving unrestricted.

        Returns:
            The parsed mint-pin payload, or an empty value when no service
            is wired and the caller tolerates failing open.

        Raises:
            Exception: Whatever the settings read raised, when ``strict``.
        """
        if self._settings_service is None:
            if strict:
                raise RuntimeError("mint-pin lookup requires a settings service under the fence")
            return ""
        try:
            return await self._settings_service.get_setting_fresh(MINT_WALLET_PIN_SETTING_KEY)
        except Exception:
            if strict:
                raise
            logger.exception(
                "PortfolioPnlSnapshotter: mint-pin lookup failed; applying unrestricted topology"
            )
            return ""

    def _log_class(
        self, wallet: str, failure_class: str, *args: object, is_exception: bool = False
    ) -> None:
        """Log one scope failure class at most once per failing streak (B4/C2).

        The four reconcile/catch-up conflict warnings and the per-scope exception
        route through the same per-``(wallet, failure_class)`` log-once set, reset
        on a clean scope; the tick still emits one aggregate warning per tick.
        """
        key = (wallet, failure_class)
        if key in self._failure_logged:
            return
        self._failure_logged.add(key)
        message = _FAILURE_MESSAGES[failure_class]
        if is_exception:
            logger.exception(message, wallet)
        else:
            logger.warning(message, wallet, *args)

    def _reset_scope_logs(self, wallet: str) -> None:
        """Clear a wallet's failure streak once it completes a clean tick (B4/C2)."""
        self._failure_logged = {
            (logged_wallet, failure_class)
            for logged_wallet, failure_class in self._failure_logged
            if logged_wallet != wallet
        }
        self._self_heal_logged.pop(wallet, None)

    def _prune_absent_scopes(self, current_wallets: set[str]) -> None:
        """Drop in-memory state for wallets absent from this discovery pass (B5)."""
        self._unsupported_logged.intersection_update(current_wallets)
        self._mint_identity_logged.intersection_update(current_wallets)
        self._no_anchor_logged.intersection_update(current_wallets)
        self._failure_logged = {
            (wallet, failure_class)
            for wallet, failure_class in self._failure_logged
            if wallet in current_wallets
        }
        self._self_heal_logged = {
            wallet: value
            for wallet, value in self._self_heal_logged.items()
            if wallet in current_wallets
        }
        self._withheld_logged = {
            wallet: value
            for wallet, value in self._withheld_logged.items()
            if wallet in current_wallets
        }
        self._recompute_withheld_logged = {
            wallet: value
            for wallet, value in self._recompute_withheld_logged.items()
            if wallet in current_wallets
        }
        self._baselines = {
            key: value
            for key, value in self._baselines.items()
            if key.split("|", 1)[0] in current_wallets
        }

    async def _process_wallet(self, repo: Repository, wallet: str) -> bool:
        """Resolve one wallet's anchored USD scope and sample it, or skip honestly.

        Returns whether the scope hit a reconcile or catch-up conflict this tick
        (so the tick counts it toward the aggregate and never resets its streak).

        The settings gate and the whole-pass fence come FIRST — before EVERY
        pass input, the pass horizon and venue topology included. Ordering is
        the point (two reviewer-caught CRITICALs): mutual exclusion of writes
        alone does not order the evidence — an instance that captured its
        context before the fence could acquire it after a sibling's corrected
        pass and CAS its fresh rows back to the stale capture; and a
        tick-frozen ``as_of`` carried across the fence forwards a stale SCD2
        horizon into every valuation read the same way. Everything mutable is
        therefore minted by :meth:`_derive_fenced_inputs` UNDER the fence. The
        fence keys on wallet, mode, and currency WITHOUT the epoch, because
        the epoch comes from the anchor — which is evidence that must already
        be read under the fence; a wallet-coarse fence is strictly safer.

        The release runs through :meth:`_release_pass_lock_terminally`, which
        drives the terminal cleanup to completion even when this coroutine is
        cancelled mid-pass (reviewer-required: a ``finally`` that merely
        awaits release once loses the holder on a second cancellation).
        """
        if self._settings_service is None:
            self._log_class(wallet, "recompute_intent_unavailable")
            return True
        pass_lock = await repo.try_acquire_pnl_scope_pass_lock(wallet, _LIVE_MODE, _USD)
        if pass_lock is None:
            self._log_class(wallet, "scope_pass_busy")
            return True
        try:
            journal_floor_pre = await repo.read_pnl_evidence_epoch()
            inputs = await self._derive_fenced_inputs(repo, wallet, journal_floor_pre, pass_lock)
            return await self._process_wallet_fenced(repo, wallet, inputs)
        finally:
            await self._release_pass_lock_terminally(pass_lock)

    async def _derive_fenced_inputs(
        self,
        repo: Repository,
        wallet: str,
        journal_floor_pre: int,
        pass_lock: PnlScopePassLock,
    ) -> _FencedScopeInputs:
        """Mint the pass horizon and venue topology UNDER the held fence.

        Args:
            repo: The repository the fenced reads go through.
            wallet: The wallet whose scope the held fence covers.
            journal_floor_pre: Evidence epoch read immediately after the
                fence was acquired, before any input of this pass.
            pass_lock: The held fence, carried so every pass mutation can
                ride the handle that proves exclusivity.

        Returns:
            The freshly minted inputs, ALWAYS. A wallet absent from the
            post-fence topology resolves to an EMPTY venue set rather than
            to ``None`` (candidate-8 blocker): an anchored scope must keep
            passing so the journal re-arm can retire its sealed history
            under the current basket, and the anchor check downstream still
            skips a wallet that never had a scope at all. The optional
            return type this method carried while it could skip is gone —
            keeping it left the caller with a branch no execution can
            reach, which coverage correctly refuses to accept.
        """
        pass_as_of = self._clock()
        credentials = await repo.list_active_wallet_credentials(pass_as_of)
        raw_pin = await self._read_mint_wallet_pin(strict=True)
        topology = await resolve_executor_topology(
            repo, credentials, raw_pin, self._clock, strict=True
        )
        venues_by_wallet = resolve_spot_venues(credentials, topology)
        return _FencedScopeInputs(
            pass_as_of=pass_as_of,
            expected_venues=venues_by_wallet.get(wallet, frozenset()),
            mint_identity_excluded=wallet in _mint_excluded_spot_wallets(credentials, topology),
            journal_floor_pre=journal_floor_pre,
            pass_lock=pass_lock,
        )

    async def _release_pass_lock_terminally(self, pass_lock: PnlScopePassLock) -> None:
        """Drive the fence release to terminal completion despite cancellation.

        The retry ladder runs in its OWN task, shielded from this coroutine's
        cancellation: a ``CancelledError`` delivered here propagates to the
        caller while the ladder keeps running in the event loop until the
        backend cleanup reaches a terminal state (reviewer-required — nested
        ``finally`` blocks alone only attempt each step once, and a repeated
        cancellation of the awaiting caller would otherwise strand the held
        lock with nobody left to retry). The task set keeps a strong
        reference so the ladder cannot be garbage-collected mid-flight.

        Args:
            pass_lock: The held fence whose release must reach terminal state.
        """
        release_task = asyncio.get_running_loop().create_task(
            self._run_release_with_retry(pass_lock)
        )
        self._release_tasks.add(release_task)
        release_task.add_done_callback(self._release_tasks.discard)
        await asyncio.shield(release_task)

    async def _run_release_with_retry(self, pass_lock: PnlScopePassLock) -> None:
        """Retry the fence release to a terminal outcome, bounded and logged.

        :meth:`PnlScopePassLock.release` keeps its cleanup action across a
        failed attempt, so each retry re-runs the full terminal cleanup. Each
        attempt runs in its OWN task and is bounded by a HARD deadline
        (candidate-8 blocker): ``wait_for`` alone must await the cancelled
        attempt's completion, so a cleanup ``finally`` that keeps awaiting
        through its cancellation stalled the whole ladder at five times the
        timeout in the reviewer's repro. Here a timed-out attempt is
        cancelled, granted a short grace, and then ABANDONED — it keeps
        running in the tracked task set while the ladder escalates to the
        lock's SYNCHRONOUS driver-level force terminate, which on
        PostgreSQL provably drops the session's advisory locks. Where no
        sync teardown exists (the SQLite sidecar) the abandonment is
        fail-closed: the file lock holds until process death and the scope
        stays busy, never double-written. Cancellation keeps the explicit
        two-sided policy (reviewer-required), but it is enforced by
        STRUCTURE rather than by an explicit branch. A real cancellation of
        THIS task surfaces from ``asyncio.wait`` itself, which this loop
        does not catch, so it propagates immediately without another
        attempt. A ``CancelledError`` retrieved from a COMPLETED attempt
        can only be the attempt's own cancellation — the ladder cannot be
        cancelled and still reach ``result()``, measured across seven
        interleavings — so it counts as a failed attempt and is retried.
        An explicit ``current_task().cancelling()`` check here would be
        unreachable code, which is why it is absent rather than merely
        untested.

        Args:
            pass_lock: The held fence to release.
        """
        for attempt in range(_RELEASE_ATTEMPTS):
            attempt_task = asyncio.get_running_loop().create_task(pass_lock.release())
            self._release_tasks.add(attempt_task)
            attempt_task.add_done_callback(self._consume_release_attempt)
            done, _pending = await asyncio.wait({attempt_task}, timeout=_RELEASE_ATTEMPT_TIMEOUT_S)
            if attempt_task in done:
                try:
                    attempt_task.result()
                    return
                except asyncio.CancelledError, Exception:
                    self._log_release_attempt_failure(attempt)
                continue
            attempt_task.cancel()
            graced, _still = await asyncio.wait({attempt_task}, timeout=_RELEASE_CANCEL_GRACE_S)
            if attempt_task in graced:
                self._log_release_attempt_failure(attempt)
                continue
            logger.critical(
                "PortfolioPnlSnapshotter: fence release attempt %s ignored its "
                "cancellation past the grace window; abandoning it and escalating "
                "to the driver-level force terminate",
                attempt + 1,
            )
            break
        if pass_lock.force_terminate():
            logger.critical(
                "PortfolioPnlSnapshotter: fence force-terminated at the driver "
                "level after the release ladder failed; the server-side lock is "
                "provably dropped"
            )
            return
        logger.critical(
            "PortfolioPnlSnapshotter: pass-fence release failed terminally and no "
            "sync teardown exists for this backend; the fence holds until session "
            "or process death (fail-closed busy, never double-written)"
        )

    def _consume_release_attempt(self, task: asyncio.Task[None]) -> None:
        """Retire one release-attempt task without leaking its exception.

        Abandoned attempts (a hung driver call outliving its cancellation
        grace) finish later in the background; retrieving the exception here
        keeps asyncio from logging 'exception was never retrieved' while the
        ladder's own per-attempt logging stays authoritative.
        """
        self._release_tasks.discard(task)
        if task.cancelled():
            return
        task.exception()

    def _log_release_attempt_failure(self, attempt: int) -> None:
        """Log a failed release attempt; the LAST one escalates to critical.

        Runs inside the ladder's exception handler so ``exc_info`` still
        carries the attempt's actual failure.

        Args:
            attempt: The zero-based index of the attempt that just failed.
        """
        if attempt + 1 == _RELEASE_ATTEMPTS:
            logger.critical(
                "PortfolioPnlSnapshotter: pass-fence release failed %s bounded "
                "attempts; escalating to the driver-level force terminate",
                _RELEASE_ATTEMPTS,
                exc_info=True,
            )

    async def _process_wallet_fenced(
        self,
        repo: Repository,
        wallet: str,
        inputs: _FencedScopeInputs,
    ) -> bool:
        """Read, capture, and sample one wallet's scope UNDER the held fence.

        The anchor is read at the PASS's own fenced horizon: an anchor
        recorded after this pass's instant belongs to the next pass, and
        letting it in here would pair a future anchor with this pass's
        evidence capture. ``journal_floor_pre`` is the evidence epoch the
        caller read IMMEDIATELY after acquiring the fence — before this
        read, before the capture, before planning, before any write — so
        the seal's journal-window check covers every evidence mutation
        that lands after the pass's very first input observation
        (candidate-8 CRITICAL: a floor read after planning left every
        planner-input mutation during derive/capture/plan below the
        window, verifiable-by-luck and permanently consumable).
        """
        expected_venues = inputs.expected_venues
        as_of = inputs.pass_as_of
        mint_identity_excluded = inputs.mint_identity_excluded
        anchor = await repo.get_portfolio_pnl_anchor(wallet, _LIVE_MODE, _USD, as_of)
        if anchor is None:
            self._log_once(
                self._no_anchor_logged,
                wallet,
                "no active USD anchor; skipping",
                reason=_SCOPE_SKIP_NO_ANCHOR,
            )
            return False
        if not expected_venues:
            if mint_identity_excluded:
                self._log_once(
                    self._mint_identity_logged,
                    wallet,
                    "no executor-backed spot venues (pinned equities token-mint identity); "
                    "retiring the anchored scope under the empty basket",
                    reason=_SCOPE_SKIP_MINT_IDENTITY,
                )
            else:
                self._log_once(
                    self._unsupported_logged,
                    wallet,
                    "no spot venues under the current topology; the anchored scope "
                    "keeps passing so history retires to withheld honestly",
                    reason=_SCOPE_SKIP_NO_SPOT_VENUES,
                )
        ctx = await self._build_scope_context(repo, wallet, anchor, inputs)
        return await self._sample_scope(repo, ctx)

    async def _build_scope_context(
        self,
        repo: Repository,
        wallet: str,
        anchor: PortfolioPnlAnchorRow,
        inputs: _FencedScopeInputs,
    ) -> _ScopeContext:
        """Assemble the immutable per-scope binding, reading durable progress.

        Also materializes the scope's pinned replay evidence exactly once, BEFORE
        ``_sample_scope`` and therefore before any write this tick can issue. A
        capture or validation failure raises here and is contained by the tick's
        per-wallet isolation, so the scope writes nothing at all — there is
        deliberately no fallback to per-chunk fresh reads, which would silently
        reopen the cross-chunk current-prefix seam.
        """
        pinned_replay_options = await capture_wallet_pnl_series_read_evidence(
            repo,
            wallet,
            _LIVE_MODE,
            anchor,
            _USD,
        )
        epoch = anchor["epoch_public_id"]
        t0 = anchor["point_time"]
        scope = PortfolioPnlSampleScope(
            wallet_public_id=wallet,
            mode=_LIVE_MODE,
            valuation_ccy=_USD,
            epoch_public_id=epoch,
            anchor_point_time=t0,
        )
        query = PortfolioPnlSampleQuery(
            wallet_public_id=wallet,
            mode=_LIVE_MODE,
            valuation_ccy=_USD,
            epoch_public_id=epoch,
            calc_version=PNL_SAMPLE_CALC_VERSION,
        )
        active_latest = await repo.get_latest_active_portfolio_pnl_sample_any_version(scope)
        stale_version = (
            active_latest is not None and active_latest["calc_version"] != PNL_SAMPLE_CALC_VERSION
        )
        latest = await repo.get_latest_portfolio_pnl_sample(query)
        progress = active_latest if stale_version else latest
        last_minute = progress["point_time"] if progress is not None else None
        durable_baseline = (
            _parse_baseline(progress["watermarks_json"]) if progress is not None else {}
        )
        return _ScopeContext(
            wallet_public_id=wallet,
            scope=scope,
            query=query,
            t0=t0,
            expected_venues=inputs.expected_venues,
            as_of=inputs.pass_as_of,
            last_minute=last_minute,
            durable_baseline=durable_baseline,
            stale_version=stale_version,
            pinned_replay_options=pinned_replay_options,
            sealed_horizon=inputs.pass_as_of.replace(second=0, microsecond=0) - _LATENESS_WINDOW,
            journal_floor_pre=inputs.journal_floor_pre,
            pass_lock=inputs.pass_lock,
        )

    def _log_once(self, seen: set[str], wallet: str, detail: str, *, reason: str) -> None:
        """Log one wallet-scoped lifecycle notice at most once per process."""
        if wallet in seen:
            return
        seen.add(wallet)
        logger.info(
            "PortfolioPnlSnapshotter: wallet %s %s",
            wallet,
            detail,
            extra={"scope_skip_reason": reason},
        )

    def _scope_key(self, ctx: _ScopeContext) -> str:
        """Return the in-memory baseline key for one scope."""
        return "|".join((ctx.wallet_public_id, _LIVE_MODE, _USD, ctx.query.epoch_public_id))

    def _seal_scope_key(self, ctx: _ScopeContext) -> str:
        """Return the DURABLE seal-cursor key: a full SHA-256 hex digest.

        The human-readable scope tuple is 82 characters for production
        UUID-shaped ids, which overflows the ``pnl_scope_seals`` key
        column's ``VARCHAR(64)`` on PostgreSQL (candidate-8 CRITICAL:
        SQLite's advisory typing and short test keys masked it). The
        64-hex digest fits the column exactly, follows the intent-key
        precedent, and a new anchor epoch yields a NEW digest — a fresh
        cursor whose first seal starts from journal epoch zero, which
        demands the maximal window rather than trusting an orphaned
        cursor.
        """
        return hashlib.sha256(self._scope_key(ctx).encode()).hexdigest()

    async def _sample_scope(self, repo: Repository, ctx: _ScopeContext) -> bool:
        """Catch up and recompute-forward any late-fill or self-heal correction.

        The durable baseline (the last sample's persisted watermark map, cached in
        memory) drives late-fill detection, so a restart no longer treats every
        post-anchor execution as a late fill (B2). Any correction — a late fill or
        a healed retryable minute — recomputes FORWARD from the earliest affected
        minute through the tip (A1). If the recompute pass aborts (a blocking
        chunk in preflight, a lost supersede CAS, or an insert conflict) the
        scope ABORTS BEFORE catch-up (decision C1): no catch-up rows are
        written and the durable baseline is left untouched, so the whole flow
        retries from durable state next tick and the late fill is not silently
        skipped. Catch-up minutes are
        inserted last so their causal peak reflects the corrections.

        The whole-pass fence and the settings gate are already held by
        :meth:`_process_wallet` — they precede even the anchor read, because
        the capture itself must be fenced (reviewer-caught CRITICAL). The
        fence (a session advisory lock on PostgreSQL, a held sidecar
        ``EXCLUSIVE`` transaction on file-backed SQLite) makes single-writer a
        PROOF instead of a deployment convention, and the caller releases it
        in ``finally`` on every path.

        Ordering carries three reviewer-proven contracts. FIRST the perishable
        recompute candidates (self-heal, standing intent, stale version,
        captured gap) are discovered and — when any exists — persisted as the
        durable intent, BEFORE the failure-prone catch-up compute: an
        exception or cancellation inside catch-up on tick N must not age a
        cutoff-boundary self-heal row out of the lookback by tick N+1 with no
        marker (the late-fill candidate needs no early marker — it derives
        from the durable baseline and survives until a clean full write
        advances it). SECOND, the sealed fill-gap verdict is revalidated after
        the LAST mutation of the WHOLE pass — catch-up included — and the
        intent is cleared only when the fully-applied pass still matches live
        fills; a flip keeps the intent standing and alarms. THIRD, an aborted
        recompute still skips catch-up (C1).

        Returns:
            Whether this scope hit a reconcile or catch-up conflict this tick.
        """
        scope_key = self._scope_key(ctx)
        self._pass_staged = []
        self._pass_baseline = {}
        baseline = self._baselines.get(scope_key, ctx.durable_baseline)
        self._pass_baseline = dict(baseline)
        early_start = await self._early_recompute_start(repo, ctx)
        if early_start is not None and not await self._write_recompute_intent(
            repo, ctx, early_start
        ):
            return True
        window = plan_catchup_window(
            ctx.as_of, ctx.last_minute, ctx.t0, finalization_lag=_LATENESS_WINDOW
        )
        try:
            catchup = (
                await self._compute_catchup(repo, ctx, window, baseline)
                if window is not None
                else None
            )
        except _RawGridViolationError as violation:
            self._log_class(
                ctx.wallet_public_id,
                "catchup_grid",
                len(violation.violations),
                violation.violations[0],
            )
            return True
        recompute_from = self._folded_recompute_start(ctx, early_start, catchup)
        recompute_tip = (
            min(ctx.last_minute, ctx.sealed_horizon) if ctx.last_minute is not None else None
        )
        if recompute_from is not None and recompute_tip is not None:
            if recompute_from <= recompute_tip and await self._recompute_forward(
                repo, ctx, recompute_from, recompute_tip, baseline
            ):
                return True
        if catchup is not None:
            if await self._insert_catchup(repo, ctx, scope_key, catchup):
                return True
        return await self._seal_scope_pass(repo, ctx)

    async def _seal_scope_pass(self, repo: Repository, ctx: _ScopeContext) -> bool:
        """Verify every generation after the pass's LAST mutation, then seal.

        The journal floor ``J_pre`` is NOT read here: it was recorded by
        :meth:`_process_wallet` immediately after the fence acquisition,
        before every derive/capture/plan/write of the pass (candidate-8
        CRITICAL), and arrives as ``ctx.journal_floor_pre``. The seal
        checks three verification generations, and finally hands the
        linearizable step to :meth:`Repository.seal_pnl_scope_pass`: ONE
        transaction that locks the epoch row every evidence writer's
        trigger locks first, refuses on any journal entry in
        ``(J_pre, J_now]`` intersecting the sealed window at or below the
        horizon, and otherwise clears the durable intent (CAS on this
        instance's generation) and advances the scope's ``{sealed_epoch,
        sealed_through}`` cursor atomically (reviewer-required; the prior
        sequential probe-then-clear shape was a proven TOCTOU).

        The verification generations: the fill-gap fresh pair; the OUTPUT
        stability of every staged chunk (the 5A engine re-runs at a fresh
        monotonic clock over the same windows, baseline and pinned options,
        and the canonical points digest must match, which folds every
        upstream engine input - lineage, accruals, refs, mark candles,
        timeline FX - into the proof without instrumenting the engine; a
        semantically equivalent input change that leaves the output
        identical passes BY DESIGN); and the fenced venue topology, which
        a frozen context cannot re-derive on its own. Any flip keeps the
        maximal intent standing and alarms.

        Returns:
            Whether the pass was refused at the seal (the flip case).
        """
        journal_floor = ctx.journal_floor_pre
        if not await revalidate_wallet_pnl_series_read_evidence(
            repo, ctx.wallet_public_id, _LIVE_MODE, ctx.pinned_replay_options
        ):
            self._log_class(ctx.wallet_public_id, "recompute_revalidation")
            await self._write_recompute_intent(repo, ctx, ctx.t0 + _MINUTE)
            return True
        output_start = await self._verify_staged_outputs(repo, ctx)
        if output_start is not None:
            self._log_class(ctx.wallet_public_id, "output_revalidation", output_start)
            await self._write_recompute_intent(repo, ctx, max(ctx.t0 + _MINUTE, output_start))
            return True
        if not await self._revalidate_fenced_topology(repo, ctx):
            self._log_class(ctx.wallet_public_id, "topology_revalidation")
            await self._write_recompute_intent(repo, ctx, ctx.t0 + _MINUTE)
            return True
        return await self._seal_atomically(repo, ctx, journal_floor)

    async def _seal_atomically(
        self, repo: Repository, ctx: _ScopeContext, journal_floor: int
    ) -> bool:
        """Run the repository's linearizable seal and translate the outcome.

        A journal hit keeps the intent standing at the earliest journaled
        data-time (maximal when any intersecting entry carries none) and
        alarms; a foreign intent generation leaves the other writer's
        marker untouched and refuses the pass.

        Returns:
            Whether the seal refused the pass.
        """
        self._sequence += 1
        key = self._recompute_intent_key(ctx)
        outcome = await repo.seal_pnl_scope_pass(
            fence=ctx.pass_lock,
            request=PnlScopeSealRequest(
                scope_key=self._seal_scope_key(ctx),
                wallet_public_id=ctx.wallet_public_id,
                intent_key=key,
                expected_pass=self._recompute_intent_pass.get(key),
                journal_floor_epoch=journal_floor,
                sealed_through=ctx.sealed_horizon,
                bus_time=self._clock(),
                session_id=self._session_id,
                sequence_id=self._sequence,
            ),
        )
        if outcome.sealed:
            return False
        if outcome.reason == "cursor_regression":
            self._log_class(ctx.wallet_public_id, "cursor_regression")
            return True
        if outcome.reason == "journal_hit":
            invalidation = outcome.invalidation
            earliest = invalidation.earliest_data_time if invalidation is not None else None
            start = (
                max(ctx.t0 + _MINUTE, earliest.replace(second=0, microsecond=0))
                if earliest is not None
                else ctx.t0 + _MINUTE
            )
            self._log_class(ctx.wallet_public_id, "evidence_journal", start)
            await self._write_recompute_intent(repo, ctx, start)
            return True
        self._log_class(ctx.wallet_public_id, "intent_generation")
        return True

    async def _verify_staged_outputs(self, repo: Repository, ctx: _ScopeContext) -> datetime | None:
        """Re-run the 5A engine over every staged chunk and compare outputs.

        The fresh runs use the CURRENT clock as their horizon (the pass's
        own reads are as-of-stable, so only a later monotonic horizon can
        observe an external restatement of the engine's upstream inputs)
        with the same chunk windows, the same baseline, and the same pinned
        replay options as the staged originals. A pass that staged nothing
        verifies trivially: it mutated nothing either.

        Args:
            repo: The repository the fresh engine runs read through.
            ctx: The scope binding of the sealed pass.

        Returns:
            ``None`` when every staged chunk's canonical points digest
            matches, else the start minute of the first diverging chunk.
        """
        if not self._pass_staged:
            return None
        fresh_ctx = replace(ctx, as_of=self._clock())
        for chunk, digest in self._pass_staged:
            fresh = await self._series(repo, fresh_ctx, chunk, self._pass_baseline)
            if _points_digest(fresh) != digest:
                return chunk.start
        return None

    async def _revalidate_fenced_topology(self, repo: Repository, ctx: _ScopeContext) -> bool:
        """Re-derive the fenced topology and compare the scope's venue set.

        A credentials or mint-pin change mid-pass alters which venues the
        planner expects, which is valuation-affecting the same way evidence
        is. Comparing the venue set suffices: the mint-exclusion flag only
        changes which notice is logged, never what is written.

        The journal floor and the fence carried into the fresh derivation
        are the pass's own — this call re-derives the TOPOLOGY, not a new
        pass, so reusing them keeps the comparison about the one thing it
        is meant to test.

        Args:
            repo: The repository the fresh derivation reads through.
            ctx: The scope binding of the sealed pass.

        Returns:
            ``True`` when the wallet still resolves to the same venue set.
        """
        fresh = await self._derive_fenced_inputs(
            repo, ctx.wallet_public_id, ctx.journal_floor_pre, ctx.pass_lock
        )
        return fresh.expected_venues == ctx.expected_venues

    async def _early_recompute_start(self, repo: Repository, ctx: _ScopeContext) -> datetime | None:
        """Return the earliest PERISHABLE recompute candidate, before catch-up.

        Self-heal rows age out of the lookback, a standing intent must fold
        monotonically, a stale tip version and a captured gap both demand the
        maximal window — all of these must be discovered (and persisted by the
        caller) BEFORE the failure-prone catch-up compute. The late-fill
        candidate is deliberately absent here: it derives from the durable
        baseline, which only advances after a clean full write, so it cannot
        perish across a failed tick.
        """
        self_heal_start = await self._self_heal_start(repo, ctx)
        intent_start = await self._read_recompute_intent(ctx)
        rearm_start = await self._journal_rearm_start(repo, ctx)
        candidates = [
            start for start in (self_heal_start, intent_start, rearm_start) if start is not None
        ]
        if ctx.stale_version:
            candidates.append(ctx.t0 + _MINUTE)
        if captured_fill_gap_reason(ctx.pinned_replay_options) is not None:
            candidates.append(ctx.t0 + _MINUTE)
        return min(candidates) if candidates else None

    async def _journal_rearm_start(self, repo: Repository, ctx: _ScopeContext) -> datetime | None:
        """Return the journal-derived recompute candidate; runs EVERY tick.

        This is the always-active trigger the sealed-cursor design requires
        (reviewer-required): a historical restatement committing AFTER a
        clear is journaled above the persisted ``sealed_epoch`` and detected
        here on the very next tick, intent or no intent. Hits at or below
        ``sealed_through`` re-arm sealed history; hits in the newly closing
        band force the recompute of that band before any later seal may
        advance the cursor. Both fold in as the same earliest-minute
        candidate, clamped to the maximal floor; an intersecting entry with
        no data-time demands the maximal window outright. A scope never
        sealed inspects the journal from epoch zero.
        """
        seal_state = await repo.read_pnl_scope_seal(self._seal_scope_key(ctx))
        floor_epoch = seal_state.sealed_epoch if seal_state is not None else 0
        invalidation = await repo.find_pnl_evidence_invalidation(
            ctx.wallet_public_id, floor_epoch, ctx.sealed_horizon
        )
        if invalidation is None:
            return None
        earliest = invalidation.earliest_data_time
        if earliest is None:
            return ctx.t0 + _MINUTE
        return max(ctx.t0 + _MINUTE, earliest.replace(second=0, microsecond=0))

    def _folded_recompute_start(
        self,
        ctx: _ScopeContext,
        early_start: datetime | None,
        catchup: _Catchup | None,
    ) -> datetime | None:
        """Fold the catch-up-derived late-fill boundary into the early start."""
        earliest_affected = (
            catchup.metadata.earliest_affected_minute
            if catchup is not None and catchup.metadata is not None
            else None
        )
        late_start = plan_late_fill_recompute(earliest_affected, ctx.last_minute)
        candidates = [start for start in (early_start, late_start) if start is not None]
        return min(candidates) if candidates else None

    async def _compute_catchup(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        window: ChunkWindow,
        baseline: Mapping[str, int],
    ) -> _Catchup:
        """Run the engine over the catch-up window, holding points for late planning.

        Points are held (not yet planned) so their causal peak is read AFTER any
        recompute-forward commits. Budget overflows subdivide the chunk.
        """
        pending: deque[ChunkWindow] = deque(
            plan_catchup_chunks(window, _POOL_KEY_ESTIMATE, work_budget=PNL_TIMELINE_MAX_WORK_UNITS)
        )
        chunks: list[tuple[ChunkWindow, PnlWalletSeriesResult]] = []
        metadata: PnlSeriesReplayMetadata | None = None
        while pending:
            chunk = pending.popleft()
            try:
                result = await self._series(repo, ctx, chunk, baseline)
            except PnlTimelineWorkBudgetError:
                pending.extendleft(reversed(self._split_chunk(chunk)))
                continue
            violations = _raw_sequence_violations(
                chunk, [point.point_time for point in result.points]
            )
            if violations:
                raise _RawGridViolationError(violations)
            chunks.append((chunk, result))
            if result.replay_metadata is not None:
                metadata = result.replay_metadata
        return _Catchup(chunks=chunks, metadata=metadata)

    async def _self_heal_start(self, repo: Repository, ctx: _ScopeContext) -> datetime | None:
        """Return the earliest retryable incomplete minute in the lookback (D10)."""
        if ctx.last_minute is None:
            return None
        cutoff = ctx.as_of.replace(second=0, microsecond=0) - SELF_HEAL_LOOKBACK
        incompletes = await repo.get_portfolio_pnl_samples(
            ctx.query, cutoff, ctx.last_minute, status="incomplete"
        )
        candidates = [
            SelfHealCandidate(
                point_time=row["point_time"],
                reason_codes=_extract_reason_codes(row["audit_json"]),
            )
            for row in incompletes
        ]
        minutes = plan_self_heal_minutes(candidates, ctx.as_of)
        if minutes:
            selected = next(
                candidate for candidate in candidates if candidate.point_time == minutes[0]
            )
            key = (minutes[0], tuple(sorted(selected.reason_codes)))
            if self._self_heal_logged.get(ctx.wallet_public_id) != key:
                logger.info(
                    "PortfolioPnlSnapshotter: wallet %s self-heal window starts at %s "
                    "with reasons %s",
                    ctx.wallet_public_id,
                    key[0],
                    key[1],
                )
                self._self_heal_logged[ctx.wallet_public_id] = key
        return minutes[0] if minutes else None

    @staticmethod
    def _split_chunk(chunk: ChunkWindow) -> list[ChunkWindow]:
        """Split one chunk into two minute-halves, refusing a single minute.

        Args:
            chunk: The over-budget chunk to subdivide.

        Returns:
            The two covering half-chunks.

        Raises:
            PnlTimelineWorkBudgetError: When a single minute already overflows.
        """
        if chunk.start == chunk.end:
            raise PnlTimelineWorkBudgetError(
                "single-minute portfolio P&L chunk exceeds the work budget"
            )
        total_minutes = int((chunk.end - chunk.start) / _MINUTE) + 1
        left_end = chunk.start + (total_minutes // 2 - 1) * _MINUTE
        return [
            ChunkWindow(start=chunk.start, end=left_end),
            ChunkWindow(start=left_end + _MINUTE, end=chunk.end),
        ]

    async def _series(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        chunk: ChunkWindow,
        baseline: Mapping[str, int],
    ) -> PnlWalletSeriesResult:
        """Run the 5A engine over one chunk with the R3 baseline watermark map.

        The replay options overlay this chunk's baseline onto the scope's pinned
        evidence via :func:`dataclasses.replace`, which keeps the SAME nested
        ``preloaded_evidence`` object for every chunk of the tick: one anchor
        read and one execution-prefix fold shared across all chunks, closing the
        cross-chunk current-prefix seam.
        """
        return await build_wallet_pnl_series(
            repo,
            ctx.wallet_public_id,
            _LIVE_MODE,
            chunk.start,
            chunk.end,
            "1m",
            ctx.as_of,
            valuation_ccy=_USD,
            policy=PnlSeriesReadPolicy(
                allow_anchor_creation=False,
                current_truth_horizon=True,
            ),
            options=replace(ctx.pinned_replay_options, baseline_watermarks=dict(baseline)),
        )

    async def _recompute_forward(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        start: datetime,
        tip: datetime,
        baseline: Mapping[str, int],
    ) -> bool:
        """Recompute ``[start .. tip]`` as a preflight-then-apply pass under CAS.

        A changed equity at ``start`` shifts the causal peak of every later
        minute, so the whole suffix through the tip is recomputed. The pass has
        two phases (joint reviewer requirement after the 2026-08-26
        recurrence): PREFLIGHT computes and guards EVERY chunk in memory before
        the first write, so a blocking chunk aborts with ZERO mutations and the
        durable trigger that scheduled this pass — a lone ``incomplete`` row, a
        stale tip version, a late-fill boundary — is still in place next tick.
        Writing earlier chunks first would consume that trigger and strand the
        aborted suffix forever. Only a fully staged pass APPLIES, chunk by
        chunk ascending; the first conflict stops the apply (C1) with the tip —
        the pass's final operation — still unwritten.

        The persisted side is read at ANY version, always. Reconciling only
        against rows stamped with the current version would leave a row written
        under a previous one invisible: the merge would then treat its minute
        as absent, take the INSERT path against a row that is still active, and
        conflict on every tick with no path forward. ``stale_version`` cannot
        stand in for this, because it is derived from the LATEST active row
        alone and goes false again as soon as newer minutes are written above
        an older row left in the middle of the window.

        Returns:
            Whether the pass aborted (a blocking chunk or an apply conflict).
        """
        if not await self._write_recompute_intent(repo, ctx, start):
            return True
        rows = await repo.get_active_portfolio_pnl_samples_any_version(ctx.scope, start, tip)
        current = {row["point_time"]: row for row in rows}
        staged = await self._preflight_recompute(repo, ctx, start, tip, baseline)
        if staged is None:
            return True
        for stage in staged:
            if await self._apply_recompute_chunk(repo, ctx, stage, current):
                self._report_recompute_withheld(ctx.wallet_public_id, completed=False)
                return True
        self._report_recompute_withheld(ctx.wallet_public_id, completed=True)
        return False

    def _recompute_intent_key(self, ctx: _ScopeContext) -> str:
        """Return the scope's durable recompute continuation setting key.

        The scope identity (wallet and epoch, two UUIDs) is folded into a
        SHA-256 digest because ``Setting.key`` is ``String(64)`` and the
        verbatim pair does not fit — PostgreSQL would reject the intent write
        BEFORE the apply phase and permanently fail every recompute closed
        (reviewer-caught; SQLite silently truncates nothing and masked it).
        The digest is deterministic per scope, which is all the contract
        needs: the same scope always reads the intent it wrote.
        """
        scope_digest = hashlib.sha256(
            f"{ctx.wallet_public_id}|{ctx.query.epoch_public_id}".encode()
        ).hexdigest()[:32]
        return f"pnl.recompute_intent.{scope_digest}"

    async def _read_recompute_intent(self, ctx: _ScopeContext) -> datetime | None:
        """Read the scope's durable recompute continuation start, if one stands.

        The intent row is the crash-safe half of the retry contract
        (reviewer-required): per-minute supersedes commit in their own
        transactions, so a crash, lost connection, or CAS abort mid-apply can
        leave the pass's own durable trigger (a lone ``incomplete`` row, a
        stale tip) already consumed by committed writes. The intent survives
        every such abort and re-enters :meth:`_recompute_start` as a candidate
        until one pass completes fully.

        The parser fails closed toward the MAXIMAL window: a value that does
        not parse, is naive or non-UTC, is not minute-aligned, or lies outside
        ``[t0 + 1m .. ctx.as_of]`` restarts from ``t0 + 1m`` rather than being
        trusted or silently dropped — a parseable-but-wrong start could skip
        the very suffix the intent exists to protect (reviewer-required).
        """
        if self._settings_service is None:
            return None
        value = await self._settings_service.get_setting_fresh(self._recompute_intent_key(ctx))
        if value is None or value == "":
            return None
        floor = ctx.t0 + _MINUTE
        ceiling = ctx.last_minute if ctx.last_minute is not None else ctx.as_of
        start_raw = value.get("start") if isinstance(value, dict) else value
        try:
            parsed = datetime.fromisoformat(str(start_raw))
        except ValueError:
            return floor
        if (
            parsed.tzinfo is None
            or parsed.utcoffset() != timedelta(0)
            or parsed != parsed.replace(second=0, microsecond=0)
            or parsed < floor
            or parsed > ceiling
        ):
            return floor
        return parsed

    async def _write_recompute_intent(
        self, repo: Repository, ctx: _ScopeContext, start: datetime
    ) -> bool:
        """Durably record the pass's start BEFORE preflight; ``False`` refuses.

        Ordering is the contract, twice over (both reviewer-caught): the
        intent must be committed before the apply phase, so no committed
        supersede can exist without a durable pointer back to the pass's
        start — and it must ALSO precede preflight, because a preflight abort
        writes nothing while the trigger that scheduled the pass can be
        perishable (a self-heal row exactly on the lookback cutoff ages out
        one tick later; a crash or cancellation mid-preflight behaves the
        same). Without a settings service there is nowhere durable to READ
        it back, so the pass refuses fail-closed instead of running
        crash-unsafely — the production wiring always provides the service.

        The write itself is the repository's atomic MIN-FOLD on the pass
        write plane (candidate-8): the fold runs row-locked in one
        transaction ON THE FENCE HANDLE, so a stale holder that lost its
        fence can neither raise the folded minimum nor clear another
        writer's protection — its fold raises on the dead handle instead.
        """
        if self._settings_service is None:
            self._log_class(ctx.wallet_public_id, "recompute_intent_unavailable")
            return False
        key = self._recompute_intent_key(ctx)
        generation = str(uuid7())
        self._sequence += 1
        await repo.fold_pnl_recompute_intent(
            key,
            start,
            generation,
            floor=ctx.t0 + _MINUTE,
            bus_time=self._clock(),
            session_id=self._session_id,
            sequence_id=self._sequence,
            fence=ctx.pass_lock,
        )
        self._recompute_intent_pass[key] = generation
        return True

    async def _preflight_recompute(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        start: datetime,
        tip: datetime,
        baseline: Mapping[str, int],
    ) -> list[_StagedRecomputeChunk] | None:
        """Compute and guard every recompute chunk before any write may happen.

        Each chunk's series and plan are staged in RAM; the plan must pass
        :func:`_blocking_recompute_holes` — any withheld minute, any duplicate,
        any minute off the expected grid, or any grid minute in neither set
        blocks. On a blocking chunk the alarm logs, the pass returns ``None``
        with nothing written anywhere, and the chunks AFTER the blocking one
        are deliberately never computed. The causal peak chains in memory:
        chunk N takes chunk N-1's carried ``plan.peak`` as its prior peak (the
        contract :class:`ChunkPlan` exposes it for), because no writes exist
        yet for a durable read to reflect.

        The durable intent was already committed before this preflight runs,
        so an abort here — a blocking chunk, an exception, a cancellation —
        leaves the pass restartable even when its original trigger is
        perishable. The remaining residual is the window of the settings
        write's own transaction, disclosed in the review record.

        Returns:
            The staged chunks in ascending order, or ``None`` on a blocking
            chunk.
        """
        self._recompute_withheld = []
        pending: deque[ChunkWindow] = deque(
            plan_catchup_chunks(
                ChunkWindow(start=start, end=tip),
                _POOL_KEY_ESTIMATE,
                work_budget=PNL_TIMELINE_MAX_WORK_UNITS,
            )
        )
        staged: list[_StagedRecomputeChunk] = []
        prior_peak = await repo.get_portfolio_pnl_sample_peak(ctx.query, start)
        while pending:
            chunk = pending.popleft()
            try:
                result = await self._series(repo, ctx, chunk, baseline)
            except PnlTimelineWorkBudgetError:
                pending.extendleft(reversed(self._split_chunk(chunk)))
                continue
            raw_violations = _raw_sequence_violations(
                chunk, [point.point_time for point in result.points]
            )
            if raw_violations:
                self._log_class(
                    ctx.wallet_public_id, "recompute_hole", len(raw_violations), raw_violations[0]
                )
                self._report_recompute_withheld(ctx.wallet_public_id, completed=False)
                return None
            plan = await self._plan_chunk(repo, ctx, result, chunk, prior_peak)
            self._recompute_withheld.extend(plan.withheld)
            holes = _blocking_recompute_holes(
                chunk,
                [sample.point_time for sample in plan.samples],
                plan.withheld,
                [point.point_time for point in result.points],
            )
            if holes:
                self._log_class(ctx.wallet_public_id, "recompute_hole", len(holes), holes[0])
                self._report_recompute_withheld(ctx.wallet_public_id, completed=False)
                return None
            staged.append(_StagedRecomputeChunk(chunk=chunk, result=result, plan=plan))
            self._pass_staged.append((chunk, _points_digest(result)))
            prior_peak = plan.peak
        return staged

    async def _apply_recompute_chunk(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        stage: _StagedRecomputeChunk,
        current: Mapping[datetime, PortfolioPnlSampleRow],
    ) -> bool:
        """Write one preflighted chunk: restored inserts FIRST, then supersedes.

        The order is load-bearing (reviewer-proven): superseding before
        inserting lets a transient insert failure strand a permanent row-less
        hole — the supersedes, including a tip restamp to the current calc
        version, are already durable, so ``stale_version`` goes false and no
        trigger ever revisits the missing minute. Committing every restored
        insert first, then superseding ascending (the tip is the last write of
        the whole pass), means any failure leaves the tip at its old version
        and the recovery trigger alive. A planned minute absent from the
        persisted rows is INSERTED (a formerly-untrusted minute a late
        execution restored — catch-up can never revisit it, decision P1); a
        changed minute is superseded; an identical recompute is settle-skipped.
        The FIRST conflict aborts (C1). Recompute never retracts — the guard
        refused any plan that fails to value a minute.

        Returns:
            Whether a write conflict occurred.
        """
        watermarks_json = _watermarks_json(stage.result.replay_metadata)
        planned = {sample.point_time: sample for sample in stage.plan.samples}
        inserts = [
            self._to_row(sample, ctx, watermarks_json)
            for point_time, sample in sorted(planned.items())
            if point_time not in current
        ]
        if inserts and await self._record_recompute_inserts(repo, ctx, inserts):
            return True
        for point_time, existing in sorted(current.items()):
            if not stage.chunk.start <= point_time <= stage.chunk.end:
                continue
            if await self._reconcile_minute(
                repo, ctx, existing, planned[point_time], watermarks_json
            ):
                return True
        return False

    async def _reconcile_minute(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        existing: PortfolioPnlSampleRow,
        sample: PlannedSample,
        watermarks_json: str,
    ) -> bool:
        """Supersede or keep one persisted minute against its planned sample.

        The guard in :meth:`_reconcile_changed` has already refused any chunk
        whose plan does not value every grid minute, so every persisted minute
        reaching here has a planned sample: the only outcomes are an identical
        settle-skip or a CAS supersede. Retraction no longer exists on this
        path by post-incident doctrine — an untrusted verdict aborts the chunk
        instead of deleting history.

        Returns:
            Whether a reconcile conflict occurred.
        """
        replacement = self._to_row(sample, ctx, watermarks_json)
        if _sample_is_settled(existing, replacement):
            return False
        return await self._supersede(repo, ctx, replacement, existing)

    async def _record_recompute_inserts(
        self, repo: Repository, ctx: _ScopeContext, rows: list[PortfolioPnlSampleRow]
    ) -> bool:
        """Insert the restored minutes via the batch writer; report any conflict (P1/B1)."""
        outcome = await repo.record_portfolio_pnl_samples(rows, ctx.scope, fence=ctx.pass_lock)
        if outcome["conflicts"]:
            self._log_class(ctx.wallet_public_id, "recompute_insert", outcome["conflicts"])
            return True
        return False

    async def _supersede(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        replacement: PortfolioPnlSampleRow,
        existing: PortfolioPnlSampleRow,
    ) -> bool:
        """CAS-supersede one changed minute; report a lost CAS for retry (B3/C1).

        Returns:
            Whether the optimistic CAS was lost.
        """
        try:
            await repo.supersede_portfolio_pnl_sample(
                ctx.scope,
                replacement,
                derived_suffix_reconciliation=True,
                expected_public_id=existing["public_id"],
                fence=ctx.pass_lock,
            )
            return False
        except PortfolioPnlSampleConflictError:
            self._log_class(ctx.wallet_public_id, "supersede_cas", replacement["point_time"])
            return True

    async def _insert_catchup(
        self, repo: Repository, ctx: _ScopeContext, scope_key: str, catchup: _Catchup
    ) -> bool:
        """Stage every catch-up chunk, then write all-or-abort; advance if clean.

        The pass is PLAN-ALL-FIRST (reviewer-caught durable hole): the raw
        grid guard alone validates the ENGINE's points, but the PLANNER may
        still withhold an interior minute it cannot value while returning its
        neighbours — writing those neighbours persists a later row whose
        watermarks advance the durable baseline past the hole, and a restart
        then resumes after it with neither a row nor a durable trigger for the
        withheld minute. Staging every chunk before the first write and
        refusing the WHOLE pass on any blocking hole (the same
        :func:`_blocking_recompute_holes` contract as the recompute path)
        makes the catch-up writer exact-cover: rows commit only when every
        planned grid minute is covered.

        Before the first mutation the durable recompute intent is written as
        the pass's continuation (reviewer-required): chunk batches commit in
        their own transactions, so a crash between them leaves a contiguous
        prefix whose tip has ADVANCED — the intent survives the crash and
        re-verifies the partially-written span under fresh evidence next
        pass, instead of trusting the interrupted one. The seal clears it
        only after the whole pass applied and revalidated.

        STOPS at the FIRST batch conflict — no LATER chunk may be written once
        any chunk conflicts, so durable progress never crosses a gap. The
        baseline advances only when every chunk committed cleanly (B1/C1);
        a blocked or conflicted pass leaves it untouched, because the baseline
        is a late-fill DETECTOR and advancing it past an unwritten minute's
        executions destroys the only trigger that would ever revisit it.

        Returns:
            Whether the pass was blocked or a chunk's batch write conflicted.
        """
        staged, withheld, blocked = await self._stage_catchup(repo, ctx, catchup)
        if blocked:
            self._report_withheld(ctx.wallet_public_id, withheld, committed=False)
            return True
        committed = False
        intent_written = False
        for _chunk, result, plan in staged:
            watermarks_json = _watermarks_json(result.replay_metadata)
            rows = [self._to_row(sample, ctx, watermarks_json) for sample in plan.samples]
            if not intent_written:
                start = self._catchup_continuation_start(ctx, rows[0]["point_time"])
                if not await self._write_recompute_intent(repo, ctx, start):
                    return True
                intent_written = True
            outcome = await repo.record_portfolio_pnl_samples(rows, ctx.scope, fence=ctx.pass_lock)
            if outcome["conflicts"]:
                self._log_class(ctx.wallet_public_id, "catchup_conflict", outcome["conflicts"])
                self._report_withheld(ctx.wallet_public_id, withheld, committed)
                return True
            committed = True
        self._report_withheld(ctx.wallet_public_id, withheld, committed)
        self._baselines[scope_key] = (
            catchup.metadata.max_scope_sequence_by_exchange if catchup.metadata is not None else {}
        )
        return False

    async def _stage_catchup(
        self, repo: Repository, ctx: _ScopeContext, catchup: _Catchup
    ) -> tuple[
        list[tuple[ChunkWindow, PnlWalletSeriesResult, ChunkPlan]],
        list[WithheldMinute],
        bool,
    ]:
        """Plan every catch-up chunk in memory before any write may happen.

        The causal peak chains through ``plan.peak`` exactly as the recompute
        preflight does, because no writes exist yet for a durable peak read to
        reflect; only the FIRST chunk reads the persisted peak. A blocking
        chunk stops the staging — later chunks are deliberately never planned,
        mirroring :meth:`_preflight_recompute`.

        Args:
            repo: The repository the staging reads go through.
            ctx: The scope binding of the running pass.
            catchup: The held engine runs to plan.

        Returns:
            The staged ``(chunk, result, plan)`` triples in ascending order,
            every withheld minute seen before the stop, and whether a blocking
            hole refused the pass.
        """
        staged: list[tuple[ChunkWindow, PnlWalletSeriesResult, ChunkPlan]] = []
        withheld: list[WithheldMinute] = []
        prior_peak: float | None = None
        first_chunk = True
        for chunk, result in catchup.chunks:
            if first_chunk:
                prior_peak = await repo.get_portfolio_pnl_sample_peak(ctx.query, chunk.start)
                first_chunk = False
            plan = await self._plan_chunk(repo, ctx, result, chunk, prior_peak)
            withheld.extend(plan.withheld)
            holes = _blocking_recompute_holes(
                chunk,
                [sample.point_time for sample in plan.samples],
                plan.withheld,
                [point.point_time for point in result.points],
            )
            if holes:
                self._log_class(ctx.wallet_public_id, "catchup_hole", len(holes), holes[0])
                return staged, withheld, True
            staged.append((chunk, result, plan))
            self._pass_staged.append((chunk, _points_digest(result)))
            prior_peak = plan.peak
        return staged, withheld, False

    def _catchup_continuation_start(self, ctx: _ScopeContext, first_minute: datetime) -> datetime:
        """Return the durable continuation start persisted before catch-up writes.

        The intent parser accepts only ``[t0 + 1m .. tip]``, and the catch-up
        minutes lie ABOVE the current tip — so the continuation is clamped to
        the persisted tip when one exists: after a partial catch-up the tip
        has advanced past it and the next pass re-verifies exactly the
        interrupted span. A scope with no persisted tip uses the maximal
        ``t0 + 1m`` floor, which the parser would fall back to anyway.

        Args:
            ctx: The scope binding of the running pass.
            first_minute: The first catch-up minute about to be written.

        Returns:
            The continuation start to fold into the durable intent.
        """
        if ctx.last_minute is None:
            return ctx.t0 + _MINUTE
        return min(ctx.last_minute, first_minute)

    def _report_withheld(
        self, wallet: str, withheld: Sequence[WithheldMinute], committed: bool
    ) -> None:
        """Alarm on minutes a scope planned and could not value, once per streak.

        Deliberately NOT routed through :meth:`_log_class`. That set is cleared by
        :meth:`_reset_scope_logs` on any tick that reports no conflict — and a
        scope withholding every minute reports no conflict at all, so the alarm
        would re-fire every tick and become the noise it exists to escape.

        The streak is keyed on what an operator would act on: the earliest hole
        and its causal reasons. A growing count under an unchanged cause is the
        same incident and stays quiet; a new earliest minute or a new reason is a
        new incident and speaks. The count still rides on the message, because a
        window that grows while the cause holds is the signature of a scope that
        is falling behind rather than one that briefly stumbled.

        Args:
            wallet: The scope's wallet public id.
            withheld: Every minute this tick planned and could not value.
            committed: Whether this tick wrote any row for this scope.
        """
        if not withheld:
            if committed:
                self._withheld_logged.pop(wallet, None)
            return
        earliest = min(minute.point_time for minute in withheld)
        reasons = tuple(sorted({reason for minute in withheld for reason in minute.reasons}))
        signature = (earliest, reasons)
        if self._withheld_logged.get(wallet) == signature:
            return
        self._withheld_logged[wallet] = signature
        logger.warning(
            "PortfolioPnlSnapshotter: wallet %s withheld %s planned minute(s) from %s; "
            "wrote_rows=%s reasons=%s",
            wallet,
            len(withheld),
            earliest,
            committed,
            reasons,
        )

    def _report_recompute_withheld(self, wallet: str, *, completed: bool) -> None:
        """Alarm on minutes a recompute planned and could not value, once per streak.

        The recompute path is the ONLY writer that can revisit a row-less
        interior minute (P1), so a minute its plan withholds stays row-less
        with no durable trace at all — exactly how the 2026-08-26 recovery run
        silently skipped the 713-minute band a second time: 2098 log lines,
        zero withheld or untrusted anywhere, because only catch-up carried this
        alarm. This is the recompute twin of :meth:`_report_withheld` with its
        own streak state, so the two paths cannot clear each other's incidents.
        The accumulated minutes are consumed here (the accumulator is
        per-scope: wallets are processed sequentially and
        :meth:`_recompute_forward` resets it before its loop). The streak
        clears only when a recompute pass COMPLETES conflict-free with nothing
        withheld — never on a conflicted abort, whose hole set may be partial.

        Args:
            wallet: The scope's wallet public id.
            completed: Whether the recompute loop finished without a conflict.
        """
        withheld = self._recompute_withheld
        self._recompute_withheld = []
        if not withheld:
            if completed:
                self._recompute_withheld_logged.pop(wallet, None)
            return
        earliest = min(minute.point_time for minute in withheld)
        reasons = tuple(sorted({reason for minute in withheld for reason in minute.reasons}))
        signature = (earliest, reasons)
        if self._recompute_withheld_logged.get(wallet) == signature:
            return
        self._recompute_withheld_logged[wallet] = signature
        logger.warning(
            "PortfolioPnlSnapshotter: wallet %s recompute withheld %s planned minute(s) "
            "from %s; completed=%s reasons=%s",
            wallet,
            len(withheld),
            earliest,
            completed,
            reasons,
        )

    async def _plan_chunk(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        result: PnlWalletSeriesResult,
        chunk: ChunkWindow,
        prior_peak: float | None,
    ) -> ChunkPlan:
        """Load a chunk's observation, price and position evidence and plan it.

        The loaded evidence is digested into the pass ledger so the seal can
        re-read it fresh and refuse to clear the intent when an external
        writer restated any of it mid-pass (reviewer-required).
        """
        observations, evidence = await self._load_chunk_evidence(repo, ctx, chunk)
        position_versions = await self._load_position_versions(repo, ctx, chunk)
        minute_inputs = [
            MinuteInputs(
                point=point,
                attempts=observations.get(point.point_time, {}),
                evidence=evidence,
            )
            for point in result.points
            if chunk.start <= point.point_time <= chunk.end
        ]
        return plan_chunk_samples(minute_inputs, ctx.expected_venues, position_versions, prior_peak)

    async def _load_position_versions(
        self, repo: Repository, ctx: _ScopeContext, chunk: ChunkWindow
    ) -> list[PositionVersion]:
        """Load the chunk's temporal position versions for the per-minute partition."""
        rows = await repo.get_pnl_scope_position_inventory_window(
            ctx.wallet_public_id, _LIVE_MODE, chunk.start, chunk.end
        )
        return [
            PositionVersion(
                entry=PositionInventoryEntry(
                    exchange=row["exchange"],
                    base_currency=row["base_currency"],
                    quantity=row["quantity"],
                    is_spot_margin=row["is_spot_margin"],
                ),
                valid_from=row["valid_from"],
                valid_to=row["valid_to"],
            )
            for row in rows
        ]

    async def _load_chunk_evidence(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        chunk: ChunkWindow,
    ) -> tuple[
        dict[datetime, dict[str, VenueAccountObservationAttemptRow]],
        ValuationEvidence,
    ]:
        """Load the temporal basket per minute and the shared crypto price plane."""
        exchanges = sorted(ctx.expected_venues)
        observations: dict[datetime, dict[str, VenueAccountObservationAttemptRow]] = {}
        currencies: set[str] = set()
        minute = chunk.start
        while minute <= chunk.end:
            attempts = await repo.get_venue_account_observation_attempts_at(
                ctx.wallet_public_id, exchanges, _LIVE_MODE, minute
            )
            observations[minute] = attempts
            for attempt in attempts.values():
                currencies |= _observed_currencies(attempt)
            minute += _MINUTE
        crypto_planes = await self._load_crypto_planes(repo, ctx, chunk, currencies)
        fiat_rates, fiat_venues, fiat_versions = await load_basket_fiat_evidence(
            repo,
            frozenset(currencies),
            chunk.start,
            chunk.end,
            ctx.as_of,
        )
        evidence = ValuationEvidence(
            fiat_rates=fiat_rates,
            fiat_venues=fiat_venues,
            fiat_versions=fiat_versions,
            crypto_planes=crypto_planes,
        )
        return observations, evidence

    async def _load_crypto_planes(
        self,
        repo: Repository,
        ctx: _ScopeContext,
        chunk: ChunkWindow,
        currencies: set[str],
    ) -> dict[tuple[str, datetime], list[CryptoUsdCandle]]:
        """Load and index the crypto→USD candle plane for the chunk's currencies."""
        if not currencies:
            return {}
        rows = await repo.get_pnl_crypto_usd_plane_candles(
            sorted(currencies), chunk.start - _MINUTE, chunk.end - _MINUTE, ctx.as_of
        )
        planes: dict[tuple[str, datetime], list[CryptoUsdCandle]] = {}
        for row in rows:
            minute = row["open_at"] + _MINUTE
            candle = CryptoUsdCandle(
                base=row["base"],
                quote=row["quote"],
                exchange=row["exchange"],
                native_symbol=row["native_symbol"],
                instrument_public_id=row["instrument_public_id"],
                candle_id=row["candle_id"],
                candle_public_id=row["candle_public_id"],
                candle_open_at=row["open_at"],
                candle_timestamp=row["candle_timestamp"],
                close=row["close"],
            )
            planes.setdefault((row["base"], minute), []).append(candle)
        return planes

    def _to_row(
        self, sample: PlannedSample, ctx: _ScopeContext, watermarks_json: str
    ) -> PortfolioPnlSampleRow:
        """Stamp write-time provenance and watermarks onto a planned sample row."""
        self._sequence += 1
        return {
            "public_id": str(uuid7()),
            "session_id": self._session_id,
            "sequence_id": self._sequence,
            "timestamp": ctx.as_of,
            "wallet_public_id": ctx.wallet_public_id,
            "mode": _LIVE_MODE,
            "valuation_ccy": _USD,
            "point_time": sample.point_time,
            "point_kind": "sample",
            "epoch_public_id": ctx.scope.epoch_public_id,
            "calc_version": PNL_SAMPLE_CALC_VERSION,
            "valuation_status": sample.valuation_status,
            "realized_pnl": sample.realized_pnl,
            "fee_pnl": sample.fee_pnl,
            "accrual_pnl": sample.accrual_pnl,
            "external_flow_adjustment": 0.0,
            "unrealized_pnl": sample.unrealized_pnl,
            "cash_usd": sample.cash_usd,
            "position_value_usd": sample.position_value_usd,
            "drawdown": sample.drawdown,
            "mark_source": sample.mark_source,
            "mark_time": sample.mark_time,
            "audit_json": sample.audit_json,
            "watermarks_json": watermarks_json,
        }


_SAMPLE_VALUE_KEYS: Final[tuple[str, ...]] = (
    "valuation_status",
    "realized_pnl",
    "fee_pnl",
    "accrual_pnl",
    "external_flow_adjustment",
    "unrealized_pnl",
    "cash_usd",
    "position_value_usd",
    "drawdown",
    "mark_source",
    "mark_time",
    "audit_json",
    "watermarks_json",
)
"""The value columns that decide whether a recompute actually changed a sample."""


def _watermarks_json(metadata: PnlSeriesReplayMetadata | None) -> str:
    """Serialize one run's advanced per-exchange watermark map canonically (B2)."""
    watermarks = metadata.max_scope_sequence_by_exchange if metadata is not None else {}
    return json.dumps(watermarks, allow_nan=False, separators=(",", ":"), sort_keys=True)


def _parse_baseline(watermarks_json: str) -> dict[str, int]:
    """Parse a persisted watermark map into the durable cold-start baseline (B2).

    A malformed or non-map payload yields an empty baseline (fail-safe: the tick
    then treats the whole suffix as potentially late, all idempotent).

    Args:
        watermarks_json: The latest active sample's persisted watermark map.

    Returns:
        The per-exchange watermark map, empty on any parse fault.
    """
    try:
        payload = json.loads(watermarks_json)
    except ValueError, TypeError:
        return {}
    if not isinstance(payload, dict):
        return {}
    return {
        exchange: sequence
        for exchange, sequence in payload.items()
        if isinstance(exchange, str)
        and isinstance(sequence, int)
        and not isinstance(sequence, bool)
    }


def _sample_values_equal(
    existing: PortfolioPnlSampleRow, replacement: PortfolioPnlSampleRow
) -> bool:
    """Return whether a recompute produced a byte-identical value for one minute."""
    left = cast(Mapping[str, object], existing)
    right = cast(Mapping[str, object], replacement)
    return all(left[key] == right[key] for key in _SAMPLE_VALUE_KEYS)


def _sample_is_settled(existing: PortfolioPnlSampleRow, replacement: PortfolioPnlSampleRow) -> bool:
    """Return whether a recompute leaves a persisted minute needing no write.

    Equal VALUES are not sufficient. The read surfaces filter on
    ``calc_version``, so a row the current algorithm reproduces exactly but
    which is still stamped with an older version is invisible to every
    version-pinned read — including the scope's own progress. That keeps
    ``stale_version`` true, which re-schedules the same from-``t0`` recompute on
    every tick, which reproduces the same rows, forever. A version bump on a
    series whose values do not change is precisely the case that loops.

    Restamping such a row is honest rather than cosmetic: the current algorithm
    ran over the same evidence and produced the same number, so the new version
    genuinely verified it. A minute the arithmetic can no longer
    reproduce never arrives here at all: it is withheld, and the recompute
    guard aborts the whole chunk before any reconcile.

    Args:
        existing: The persisted row.
        replacement: The row the recompute produced for the same minute.

    Returns:
        Whether both the values and the algorithm version already agree.
    """
    return (
        _sample_values_equal(existing, replacement)
        and existing["calc_version"] == replacement["calc_version"]
    )


def _observed_currencies(attempt: VenueAccountObservationAttemptRow) -> set[str]:
    """Best-effort collect the non-USD currencies one attempt reports.

    Used only to size the crypto price-plane load; a malformed or unobserved
    attempt contributes nothing and the planner still fails the minute closed.

    Args:
        attempt: One observation attempt row.

    Returns:
        The non-USD currency codes in the attempt's balances, or an empty set.
    """
    currencies = _observed_balance_currencies(attempt)
    currencies |= _observed_position_quote_currencies(attempt)
    return currencies


def _observed_balance_currencies(attempt: VenueAccountObservationAttemptRow) -> set[str]:
    """Collect valid non-USD balance currencies without certifying the payload."""
    balances_json = attempt["balances_json"] if attempt["balance_status"] == "observed" else None
    if balances_json is None:
        return set()
    try:
        payload = json.loads(balances_json)
    except ValueError, TypeError:
        return set()
    if not isinstance(payload, list):
        return set()
    currencies: set[str] = set()
    for entry in payload:
        if isinstance(entry, dict):
            currency = entry.get("currency")
            if isinstance(currency, str) and currency and currency != _USD:
                currencies.add(currency)
    return currencies


def _observed_position_quote_currencies(
    attempt: VenueAccountObservationAttemptRow,
) -> set[str]:
    """Collect canonical non-USD position quotes for evidence preloading."""
    positions_json = (
        attempt["open_positions_json"] if attempt["position_status"] == "observed" else None
    )
    if positions_json is None:
        return set()
    try:
        positions = json.loads(positions_json)
    except ValueError, TypeError:
        return set()
    if not isinstance(positions, list):
        return set()
    currencies: set[str] = set()
    for entry in positions:
        if not isinstance(entry, dict):
            continue
        symbol = entry.get("symbol")
        if not isinstance(symbol, str):
            continue
        parts = symbol.split("-")
        if len(parts) == 2 and parts[1] != _USD:
            currencies.add(parts[1])
    return currencies


def _extract_reason_codes(audit_json: str) -> frozenset[str]:
    """Extract the reason codes from a persisted sample's audit JSON, verbatim.

    Tokens are returned exactly as persisted, never narrowed to a canonical
    member: a row this binary did not write may carry a code a newer writer
    introduced, and the eligibility decision belongs to
    :func:`plan_self_heal_minutes`' FINAL deny-list, not to this reader. Mapping
    an unrecognised token onto a terminal code here would silently strand every
    minute a newer writer produced.

    Args:
        audit_json: The ``incomplete`` sample's audit envelope.

    Returns:
        The reason codes recorded on the sample, empty on a missing or malformed
        envelope (the planner never persisted such a row, so it never self-heals).
    """
    try:
        payload = json.loads(audit_json)
    except ValueError, TypeError:
        return frozenset()
    if not isinstance(payload, dict):
        return frozenset()
    raw = payload.get("reason_codes", [])
    if not isinstance(raw, list):
        return frozenset()
    return frozenset(code for code in raw if isinstance(code, str))
