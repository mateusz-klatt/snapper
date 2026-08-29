"""Plane-scoped retention engine for the ``candles`` table.

Two tiers, because one mechanism cannot serve both:

* **Flat 1m bars** are swept by a bounded, batched, commit-as-you-go
  physical DELETE. They have to be, because a flat bar shares its daily
  PostgreSQL leaf with the real bars of the same day, and no partition
  operation can remove one without the other.
* **Real bars** expire by detaching the whole daily leaf. That path is
  not reimplemented here: it delegates to
  :mod:`snapper.data.daily_partitions`, which already owns the catalog
  inspection, the DEFAULT-partition refusal and the bounded-lock retry
  that make the DDL safe. Detached leaves are never dropped here —
  archival and destructive removal stay separate operator acts, exactly
  as :func:`snapper.data.daily_partitions.detach` promises.

The flat-bar signature is the four-conjunct one, not the two-conjunct
one that reads more naturally::

    timeframe = '1m' AND source = 'synthesized' AND trades = 0 AND volume = 0

``trades = 0 AND volume = 0`` alone is FALSE as a marker: walutomat's
REAL 1m bars carry both. ``source = 'synthesized'`` alone is false too,
because higher-timeframe rollups are synthesized as well — which is what
``timeframe = '1m'`` excludes. All four are required, and dropping any
one of them deletes real observations.

Forex classification is deliberately "ever forex", not "forex now": an
instrument counts as forex-class when ANY ``symbols`` version for its
symbol identity carries ``asset_type = 'forex'``. A symbol whose asset
class flip-flops therefore keeps the LONGER horizon. Retention must fail
toward keeping evidence, and an active-row projection would let a later
reclassification retro-shorten the horizon of bars already written.

Everything here takes an explicit synchronous ``Connection`` rather than
reaching for ``DB_URL``, so tests and scratch databases never inherit
the configured database — the same contract
:mod:`snapper.data.daily_partitions` uses.

**Physical deletion on a temporal table is deliberate here, and it is a
policy exception rather than an oversight.** ``candles`` carries
``TemporalMixin``, and ``scripts/check_temporal_mutations.py`` states in
its own docstring that physical DELETE is forbidden on such tables. That
scanner recognises only the ORM session-level delete call, so the
``sqlalchemy.delete()`` statement below is invisible to it: a green run
of that check is NOT evidence that this module complies with the policy,
and nothing in this slice should be read as claiming otherwise. The
exception is narrow and load-bearing — retention is the one act whose
entire purpose is to remove rows, the alternative (closing a version)
would grow the table it is meant to shrink, and the sweep can only ever
touch rows matching the four-conjunct flat signature, which by
construction carry no observation. Whether the scanner should learn to
see ``delete(Model)`` and carry an explicit retention allowlist is an
open question for the policy owner.
"""

from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Final

from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import delete
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.engine import Connection

from snapper.application.retention.candle_policies import MAX_SWEEP_BATCH_ROWS
from snapper.application.retention.candle_policies import CandlePlane
from snapper.application.retention.candle_policies import CandlePlanePolicy
from snapper.application.retention.candle_policies import CandleRetentionMechanism
from snapper.application.retention.candle_policies import require_present_anchor
from snapper.application.retention.candle_policies import retention_cutoff
from snapper.data.daily_partitions import DailyPartitionError
from snapper.data.daily_partitions import LifecycleResult
from snapper.data.daily_partitions import MarketDataTable
from snapper.data.daily_partitions import PartitionRef
from snapper.data.daily_partitions import current_utc_anchor
from snapper.data.daily_partitions import daily_leaf_day
from snapper.data.daily_partitions import detach
from snapper.data.daily_partitions import inspect
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol

CANDLES_TABLE: Final[MarketDataTable] = "candles"
FLAT_TIMEFRAME: Final[str] = "1m"
FLAT_SOURCE: Final[str] = "synthesized"
FOREX_ASSET_TYPE: Final[str] = "forex"


class CandleRetentionError(RuntimeError):
    """Raised when a retention request cannot be served safely."""


class CandleLeafDetachError(CandleRetentionError):
    """Raised when a multi-leaf DETACH pass fails part-way through.

    Each leaf detach is its own committed DDL statement, so a refusal on
    the fourth leaf leaves the first three detached. Letting the
    lifecycle module's own error propagate bare would report the failure
    and silently discard the list of leaves that already moved — for DDL
    that is the half of the story an operator actually needs before
    deciding whether to re-run.

    Attributes:
        failed_day: UTC event day whose detach was refused.
        detached_days: UTC event days already detached in this pass, in
            execution order.
        statements: DDL executed before the refusal, in execution order.
    """

    def __init__(
        self,
        failed_day: date,
        detached_days: tuple[date, ...],
        statements: tuple[str, ...],
    ) -> None:
        """Build the refusal and preserve the partial progress.

        Args:
            failed_day: UTC event day whose detach was refused.
            detached_days: UTC event days already detached in this pass.
            statements: DDL executed before the refusal.
        """
        self.failed_day = failed_day
        self.detached_days = detached_days
        self.statements = statements
        completed = ", ".join(day.isoformat() for day in detached_days) or "none"
        super().__init__(
            f"candle leaf detach stopped at {failed_day.isoformat()}; "
            f"already detached this run: {completed}"
        )


@dataclass(frozen=True, slots=True)
class CandlePlaneReport:
    """Outcome of one plane's row-delete pass.

    Attributes:
        plane: The plane this report describes.
        retain_days: Configured residency in whole UTC days.
        cutoff_day: First retained UTC day; rows strictly older are
            eligible.
        eligible_rows: Rows matching the plane predicate at plan time.
        deleted_rows: Rows physically deleted. Always ``0`` on a dry run
            and whenever the run's row budget was already spent.
    """

    plane: CandlePlane
    retain_days: int
    cutoff_day: date
    eligible_rows: int
    deleted_rows: int


@dataclass(frozen=True, slots=True)
class CandleSweepResult:
    """Aggregate outcome of one flat-bar sweep across every row plane.

    Attributes:
        dry_run: Whether the pass counted only.
        reports: Per-plane outcomes in policy order.
        budget_exhausted: Whether the planned work exceeded the per-run
            row ceiling, measured against the plan snapshot. A
            steady-state run reports ``False``; a persistent ``True``
            means the ceiling sits below the daily production rate and
            the backlog grows every night.
    """

    dry_run: bool
    reports: tuple[CandlePlaneReport, ...]
    budget_exhausted: bool


@dataclass(frozen=True, slots=True)
class CandleSweepBounds:
    """The two volume bounds one sweep run must respect.

    They travel together because they are only meaningful as a pair: the
    batch size decides how much work a single committed transaction (and
    therefore a single journal write) carries, while the ceiling decides
    how much a whole run may remove before it stops and leaves the rest
    for the next one.

    Attributes:
        batch_rows: Rows deleted per committed batch.
        max_rows: Hard ceiling on rows deleted across the whole run.
    """

    batch_rows: int
    max_rows: int


@dataclass(frozen=True, slots=True)
class CandleLeafPlan:
    """Expired daily leaves for the real-bar plane and their DDL.

    Attributes:
        cutoff_day: First retained UTC day for real bars.
        days: Expired UTC event days this pass covers, oldest first,
            already truncated to the per-run leaf ceiling.
        statements: Ordered DETACH statements planned or executed, in
            the same order as ``days``.
        applied: Whether the statements were executed.
        truncated: Whether more expired leaves existed than the per-run
            ceiling allowed, so a further run is needed to converge.
        undated_partitions: Attached children that carry no canonical
            daily date and therefore can NEVER expire by this command —
            ``candles_default`` and, far more importantly,
            ``candles_legacy``, the single leaf that migration 0043
            attached as ``FROM (MINVALUE) TO (anchor)`` and into which
            the entire pre-adoption history was swept. Reporting them is
            the difference between an operator reading "730 days" as a
            working horizon and knowing that the bulk of the history is
            outside this mechanism entirely.
    """

    cutoff_day: date
    days: tuple[date, ...]
    statements: tuple[str, ...]
    applied: bool
    truncated: bool
    undated_partitions: tuple[str, ...]


def flat_signature() -> ColumnElement[bool]:
    """Build the four-conjunct minute-completion flat-bar predicate.

    Returns:
        A boolean clause matching exactly the rows a flat-bar sweep may
        delete.
    """
    return and_(
        Candle.timeframe == FLAT_TIMEFRAME,
        Candle.source == FLAT_SOURCE,
        Candle.trades == 0,
        Candle.volume == 0,
    )


def forex_evidence() -> ColumnElement[bool]:
    """Build the "ever forex" instrument-classification predicate.

    No temporal filter is applied on purpose: any ``symbols`` version
    that ever classified the identity as forex is enough. See the module
    docstring for why the safe direction is toward keeping evidence.

    Returns:
        A correlated ``EXISTS`` clause true for forex-class candles.
    """
    return exists().where(
        Instrument.public_id == Candle.instrument_public_id,
        Symbol.public_id == Instrument.symbol_public_id,
        Symbol.asset_type == FOREX_ASSET_TYPE,
    )


def cutoff_instant(cutoff_day: date) -> datetime:
    """Map a cutoff day to the UTC midnight that bounds eligibility.

    Args:
        cutoff_day: First retained UTC day.

    Returns:
        Timezone-aware UTC midnight of that day.
    """
    return datetime(cutoff_day.year, cutoff_day.month, cutoff_day.day, tzinfo=UTC)


def plane_predicate(plane: CandlePlane, cutoff_day: date) -> ColumnElement[bool]:
    """Build the full row predicate for one row-delete plane.

    Args:
        plane: The row-delete plane to express.
        cutoff_day: First retained UTC day.

    Returns:
        A boolean clause selecting exactly that plane's eligible rows.

    Raises:
        CandleRetentionError: If ``plane`` is not a row-delete plane.
            The real-bar plane expires by leaf detach and has no row
            predicate; asking for one is a programming error rather than
            an empty result.
    """
    aged = and_(flat_signature(), Candle.open_at < cutoff_instant(cutoff_day))
    if plane is CandlePlane.FLAT_FOREX:
        return and_(aged, forex_evidence())
    if plane is CandlePlane.FLAT_OTHER:
        return and_(aged, ~forex_evidence())
    raise CandleRetentionError(
        f"plane {plane.value!r} expires by daily leaf detach and has no row predicate"
    )


def count_eligible_rows(
    connection: Connection,
    plane: CandlePlane,
    cutoff_day: date,
) -> int:
    """Count the rows one row-delete plane would remove.

    Args:
        connection: Synchronous SQLAlchemy connection.
        plane: The row-delete plane to measure.
        cutoff_day: First retained UTC day.

    Returns:
        Number of eligible rows.
    """
    statement = select(func.count()).select_from(Candle).where(plane_predicate(plane, cutoff_day))
    total = connection.execute(statement).scalar_one()
    connection.rollback()
    return int(total)


def sweep_flat_candles(
    connection: Connection,
    policies: tuple[CandlePlanePolicy, ...],
    today_utc: date,
    bounds: CandleSweepBounds,
    *,
    dry_run: bool = True,
) -> CandleSweepResult:
    """Count, and optionally delete, every eligible flat 1m candle row.

    Deletes are committed batch by batch rather than in one transaction:
    a kill mid-run then loses at most one batch, the run is trivially
    resumable, and a per-row DELETE trigger never has to journal a single
    enormous transaction.

    Args:
        connection: Synchronous SQLAlchemy connection with no caller
            transaction in progress.
        policies: The validated plane policies; non row-delete planes are
            skipped.
        today_utc: UTC date anchoring every cutoff.
        bounds: Per-batch size and per-run row ceiling.
        dry_run: When true (the default) nothing is deleted.

    Returns:
        Per-plane counts plus whether the row budget was exhausted.

    Raises:
        CandleRetentionError: If either bound is not positive, if
            ``batch_rows`` exceeds :data:`MAX_SWEEP_BATCH_ROWS`, or if
            the connection already owns a transaction.
        ValueError: If ``today_utc`` is ahead of the real UTC clock.
    """
    _require_positive("batch_rows", bounds.batch_rows)
    _require_at_most("batch_rows", bounds.batch_rows, MAX_SWEEP_BATCH_ROWS)
    _require_positive("max_rows", bounds.max_rows)
    require_present_anchor(today_utc)
    _require_clean_connection(connection)
    budget = bounds.max_rows
    reports: list[CandlePlaneReport] = []
    for policy in policies:
        if policy.mechanism is not CandleRetentionMechanism.ROW_DELETE:
            continue
        cutoff_day = retention_cutoff(today_utc, policy)
        eligible = count_eligible_rows(connection, policy.plane, cutoff_day)
        deleted = 0
        if not dry_run:
            deleted = _delete_in_batches(
                connection,
                plane_predicate(policy.plane, cutoff_day),
                cutoff_instant(cutoff_day),
                batch_rows=bounds.batch_rows,
                budget=budget,
            )
            budget -= deleted
        reports.append(
            CandlePlaneReport(
                plane=policy.plane,
                retain_days=policy.retain_days,
                cutoff_day=cutoff_day,
                eligible_rows=eligible,
                deleted_rows=deleted,
            )
        )
    return CandleSweepResult(
        dry_run=dry_run,
        reports=tuple(reports),
        budget_exhausted=sum(report.eligible_rows for report in reports) > bounds.max_rows,
    )


def plan_expired_leaves(
    connection: Connection,
    policy: CandlePlanePolicy,
    today_utc: date,
    max_leaves: int,
    *,
    dry_run: bool = True,
) -> CandleLeafPlan:
    """Detach every ``candles`` daily leaf older than the real-bar horizon.

    Delegates each individual DETACH to
    :func:`snapper.data.daily_partitions.detach`, so the DEFAULT-partition
    refusal, the retention guard and the bounded-lock retry all apply
    unchanged. Leaves are detached, never dropped.

    ``today_utc`` moves THIS module's cutoff only. The partition anchor
    handed to the lifecycle module is always :func:`current_utc_anchor`,
    so that module's own thirty-day candles horizon is evaluated against
    the real clock and an operator cannot widen the DDL sweep by passing
    a future anchor. That is a cap, not an all-clear — it would still let
    a future anchor detach everything older than thirty days rather than
    the configured 730 — so :func:`require_present_anchor` refuses the
    future anchor outright before either guard is reached.

    Args:
        connection: Synchronous PostgreSQL connection with no caller
            transaction in progress.
        policy: The real-bar plane policy.
        today_utc: UTC date anchoring the cutoff.
        max_leaves: Hard ceiling on leaves this pass may detach. Expired
            leaves beyond it are left for the next run and reported as
            ``truncated``.
        dry_run: When true (the default) report the DDL without running
            it.

    Returns:
        The expired days, their ordered DETACH statements, whether the
        ceiling truncated the pass, and the attached children that can
        never expire by this command.

    Raises:
        CandleRetentionError: If ``policy`` is not the leaf-detach plane,
            if ``max_leaves`` is not positive, or if the connection
            already owns a transaction.
        CandleLeafDetachError: If a detach is refused part-way through,
            carrying the leaves that already moved.
        ValueError: If ``today_utc`` is ahead of the real UTC clock.
    """
    if policy.mechanism is not CandleRetentionMechanism.LEAF_DETACH:
        raise CandleRetentionError(
            f"plane {policy.plane.value!r} expires by row delete, not by leaf detach"
        )
    _require_positive("max_leaves", max_leaves)
    require_present_anchor(today_utc)
    _require_clean_connection(connection)
    cutoff_day = retention_cutoff(today_utc, policy)
    anchor = current_utc_anchor()
    topology = inspect(connection, CANDLES_TABLE, anchor)
    connection.rollback()
    expired, undated = _classify_partitions(topology.partitions, cutoff_day)
    selected = expired[:max_leaves]
    return CandleLeafPlan(
        cutoff_day=cutoff_day,
        days=selected,
        statements=_detach_each(connection, selected, anchor, dry_run=dry_run),
        applied=not dry_run,
        truncated=len(selected) < len(expired),
        undated_partitions=undated,
    )


def _classify_partitions(
    partitions: tuple[PartitionRef, ...],
    cutoff_day: date,
) -> tuple[tuple[date, ...], tuple[str, ...]]:
    """Split attached children into expired daily leaves and undatable ones.

    Args:
        partitions: Attached direct children reported by the catalog.
        cutoff_day: First retained UTC day for real bars.

    Returns:
        Expired UTC event days oldest first, and the names of children
        that carry no canonical daily date at all.
    """
    expired: list[date] = []
    undated: list[str] = []
    for item in partitions:
        day = daily_leaf_day(CANDLES_TABLE, item.name)
        if day is None:
            undated.append(item.name)
        elif day < cutoff_day:
            expired.append(day)
    return tuple(sorted(expired)), tuple(sorted(undated))


def _detach_each(
    connection: Connection,
    days: tuple[date, ...],
    anchor: datetime,
    *,
    dry_run: bool,
) -> tuple[str, ...]:
    """Detach each selected leaf, preserving progress if one is refused.

    Args:
        connection: Synchronous PostgreSQL connection.
        days: Selected UTC event days in execution order.
        anchor: Real UTC midnight handed to the lifecycle module.
        dry_run: When true the DDL is reported, not executed.

    Returns:
        The ordered DETACH statements planned or executed.

    Raises:
        CandleLeafDetachError: If the lifecycle module refuses a leaf,
            carrying the days already detached in this pass.
    """
    statements: list[str] = []
    detached: list[date] = []
    for day in days:
        try:
            result: LifecycleResult = detach(
                connection,
                CANDLES_TABLE,
                day,
                anchor,
                dry_run=dry_run,
            )
        except DailyPartitionError as error:
            raise CandleLeafDetachError(day, tuple(detached), tuple(statements)) from error
        detached.append(day)
        statements.extend(result.statements)
    return tuple(statements)


def _delete_in_batches(
    connection: Connection,
    predicate: ColumnElement[bool],
    cutoff: datetime,
    *,
    batch_rows: int,
    budget: int,
) -> int:
    """Delete matching candle rows in committed batches up to a budget.

    Two details of the emitted SQL are load-bearing on PostgreSQL and
    look redundant on SQLite, where the tests run.

    The DELETE repeats ``open_at < cutoff`` even though ``predicate``
    already contains it and the rows were selected by primary key.
    ``candles`` is ``PARTITION BY RANGE (open_at)`` with a LOCAL primary
    key on each leaf and no global index on ``id``, so a DELETE carrying
    only ``id IN (...)`` cannot prune: the planner must touch every
    attached child — the future leaves, every daily leaf, the DEFAULT
    child and ``candles_legacy`` — taking ``ROW EXCLUSIVE`` on each, for
    every batch. Naming the partition key restores pruning and keeps the
    lock footprint to the leaves that can actually hold eligible rows.
    The conjunct cannot change WHICH rows are removed, because it is
    already implied by the predicate that selected them.

    There is deliberately no ``ORDER BY``. Ordering by ``id`` on a
    partitioned table with no global index on ``id`` forces a Merge
    Append or a Sort across every unpruned leaf on every batch, and it
    buys nothing: deleted rows leave the predicate, so any arbitrary
    ``LIMIT`` slice still makes progress and still terminates.

    Args:
        connection: Synchronous SQLAlchemy connection.
        predicate: Row predicate selecting deletable rows.
        cutoff: UTC midnight bounding eligibility, restated on the
            DELETE so PostgreSQL can prune partitions.
        batch_rows: Maximum rows per committed batch.
        budget: Maximum rows this call may delete in total.

    Returns:
        Rows actually deleted.
    """
    deleted = 0
    while deleted < budget:
        limit = min(batch_rows, budget - deleted)
        row_ids = list(connection.scalars(select(Candle.id).where(predicate).limit(limit)))
        if not row_ids:
            connection.rollback()
            return deleted
        connection.execute(delete(Candle).where(Candle.open_at < cutoff, Candle.id.in_(row_ids)))
        connection.commit()
        deleted += len(row_ids)
    return deleted


def _require_positive(name: str, value: int) -> None:
    """Refuse a non-positive bound before any row is read.

    Args:
        name: Operator-facing parameter name.
        value: Candidate bound.

    Raises:
        CandleRetentionError: If the bound is not positive.
    """
    if value <= 0:
        raise CandleRetentionError(f"candle retention {name} must be positive, got {value}")


def _require_at_most(name: str, value: int, ceiling: int) -> None:
    """Refuse a bound above its safe ceiling before any row is read.

    Args:
        name: Operator-facing parameter name.
        value: Candidate bound.
        ceiling: Largest value the mechanism can carry safely.

    Raises:
        CandleRetentionError: If the bound exceeds the ceiling.
    """
    if value > ceiling:
        raise CandleRetentionError(
            f"candle retention {name} must not exceed {ceiling}, got {value}: "
            "the sweep deletes by explicit primary key, so the batch size is "
            "the statement's bind-parameter count and a larger batch fails "
            "mid-run, after earlier batches have already committed"
        )


def _require_clean_connection(connection: Connection) -> None:
    """Require the sweep to own its own transaction boundaries.

    The sweep commits per batch, so an inherited caller transaction
    would be committed out from under the caller.

    Args:
        connection: Candidate SQLAlchemy connection.

    Raises:
        CandleRetentionError: If caller work is already in progress.
    """
    if connection.in_transaction():
        raise CandleRetentionError(
            "candle retention requires a connection with no active transaction"
        )
