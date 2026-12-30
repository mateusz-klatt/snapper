"""Detect newly discovered native ledger postings inside a certified cash interval."""

import re
from bisect import bisect_left
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import JSON
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import cast
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import type_coerce
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_loss_risk import DERIVATIVES_LEDGER_RESULT_TYPES
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.margin_cash_lineage_types import MarginCashCutLineage
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation

_NATIVE_FORMAT = "kraken_native_cursor_v1"
_TIME_LEXEME = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_POSTGRESQL_LATE_POSTING_SQL = text(r"""
    WITH certified(terminal_started_at, iv_start, iv_end, include_start) AS (
        SELECT * FROM unnest(
            CAST(:term_starts AS timestamptz[]),
            CAST(:starts AS numeric[]),
            CAST(:ends AS numeric[]),
            CAST(:inc_starts AS boolean[])
        )
    ),
    events AS (
        SELECT terminal_started_at AS ts, 1 AS prio, iv_end AS mark_end,
               NULL::numeric AS stamp, FALSE AS bad, NULL::uuid AS obs_id
        FROM certified
        UNION ALL
        SELECT r.started_at AS ts, 0 AS prio, NULL::numeric AS mark_end,
               CASE
                   WHEN length(e.ledger_time_text) > 64
                        OR e.ledger_time_text !~ '^-?[0-9]+(\.[0-9]+)?$'
                   THEN NULL
                   ELSE CAST(e.ledger_time_text AS numeric)
               END AS stamp,
               (
                   length(e.ledger_time_text) > 64
                   OR e.ledger_time_text !~ '^-?[0-9]+(\.[0-9]+)?$'
               ) AS bad,
               r.observation_id AS obs_id
        FROM venue_ledger_entries AS e
        JOIN venue_ledger_window_observations AS r
          ON r.observation_id = e.observation_id
         AND r.wallet_public_id = e.wallet_public_id
         AND r.exchange = e.exchange
         AND r.mode = e.mode
        WHERE e.wallet_public_id = CAST(:wallet AS uuid)
          AND e.exchange = :exchange
          AND e.mode = :mode
          AND r.started_at > :min_started
          AND (
              length(e.ledger_time_text) > 64
              OR e.ledger_time_text !~ '^-?[0-9]+(\.[0-9]+)?$'
              OR NOT (
                  e.ledger_type = ANY(CAST(:deriv AS text[]))
                  AND e.subtype = ''
                  AND e.aclass = 'currency'
              )
          )
    ),
    swept AS (
        SELECT ts, prio, stamp, bad, obs_id,
               MAX(mark_end) OVER (
                   ORDER BY ts ASC, prio ASC
                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
               ) AS max_prev_end
        FROM events
    ),
    suspects AS MATERIALIZED (
        SELECT ts, stamp, bad, obs_id
        FROM swept
        WHERE prio = 0
          AND (bad OR (max_prev_end IS NOT NULL AND stamp <= max_prev_end))
    )
    SELECT 1
    FROM suspects AS s
    JOIN venue_ledger_window_observations AS r
      ON r.observation_id = s.obs_id
     AND r.wallet_public_id = CAST(:wallet AS uuid)
     AND r.exchange = :exchange
     AND r.mode = :mode
    WHERE (CAST(r.pages_json AS json) ->> 'format') = :native_format
      AND (
          s.bad
          OR EXISTS (
              SELECT 1 FROM certified AS c
              WHERE s.ts > c.terminal_started_at
                AND s.stamp <= c.iv_end
                AND (
                    s.stamp > c.iv_start
                    OR (c.include_start AND s.stamp = c.iv_start)
                )
          )
      )
    LIMIT 1
    """)


@dataclass(frozen=True, slots=True)
class CertifiedNativeScope:
    """Wallet, exchange and mode scope for a certified native ledger stream."""

    wallet_public_id: str
    exchange: str
    mode: str


@dataclass(frozen=True, slots=True)
class CertifiedNativeInterval:
    """One certified historical native interval and its closing receipt start time."""

    terminal_started_at: datetime
    start: Decimal
    end: Decimal
    include_start: bool = False


def _later_postings_since(
    scope: CertifiedNativeScope, started_after: datetime
) -> Select[str, str, str, str, datetime, str]:
    """Select first observations from later passes after ``started_after``."""
    entry = VenueLedgerEntry
    receipt = VenueLedgerWindowObservation
    return (
        select(
            entry.ledger_time_text,
            entry.ledger_type,
            entry.subtype,
            entry.aclass,
            receipt.started_at,
            receipt.observation_id,
        )
        .join(
            receipt,
            and_(
                receipt.observation_id == entry.observation_id,
                receipt.wallet_public_id == entry.wallet_public_id,
                receipt.exchange == entry.exchange,
                receipt.mode == entry.mode,
            ),
        )
        .where(
            entry.wallet_public_id == scope.wallet_public_id,
            entry.exchange == scope.exchange,
            entry.mode == scope.mode,
            receipt.started_at > started_after,
        )
    )


async def _any_native_cursor_receipt(
    session: AsyncSession, scope: CertifiedNativeScope, observation_ids: set[str], dialect: str
) -> bool:
    """Confirm whether any suspect observation came from a native cursor receipt."""
    receipt = VenueLedgerWindowObservation
    document = (
        cast(receipt.pages_json, JSON)
        if dialect == "postgresql"
        else type_coerce(receipt.pages_json, JSON)
    )
    statement = select(receipt.observation_id).where(
        receipt.observation_id.in_(observation_ids),
        receipt.wallet_public_id == scope.wallet_public_id,
        receipt.exchange == scope.exchange,
        receipt.mode == scope.mode,
        document["format"].as_string() == _NATIVE_FORMAT,
    )
    return await session.scalar(statement.limit(1)) is not None


async def _postgresql_intervals_have_late_postings(
    session: AsyncSession,
    scope: CertifiedNativeScope,
    ordered: Sequence[CertifiedNativeInterval],
) -> bool:
    """Execute the single-pass exact decimal sweep directly in PostgreSQL."""
    params = {
        "term_starts": [item.terminal_started_at for item in ordered],
        "starts": [item.start for item in ordered],
        "ends": [item.end for item in ordered],
        "inc_starts": [item.include_start for item in ordered],
        "wallet": scope.wallet_public_id,
        "exchange": scope.exchange,
        "mode": scope.mode,
        "min_started": ordered[0].terminal_started_at,
        "deriv": list(DERIVATIVES_LEDGER_RESULT_TYPES),
        "native_format": _NATIVE_FORMAT,
    }
    return await session.scalar(_POSTGRESQL_LATE_POSTING_SQL, params) is not None


def _posting_hits_any_interval(
    ordered: Sequence[CertifiedNativeInterval],
    started_times: Sequence[datetime],
    prefix_max_end: Sequence[Decimal],
    started_at: datetime,
    stamp: Decimal,
) -> bool:
    """Check whether a posting from ``started_at`` falls inside any earlier interval."""
    upper = bisect_left(started_times, started_at)
    for pos in range(upper - 1, -1, -1):
        if prefix_max_end[pos] < stamp:
            break
        interval = ordered[pos]
        if stamp <= interval.end and (
            interval.start < stamp or (interval.include_start and interval.start == stamp)
        ):
            return True
    return False


async def margin_cash_intervals_have_late_postings(
    session: AsyncSession,
    scope: CertifiedNativeScope,
    intervals: Sequence[CertifiedNativeInterval],
) -> bool:
    """Scan later native Spot ledger postings once across all certified intervals.

    Futures-wallet result postings do not move Spot cash and cannot invalidate a
    certified Spot interval when their timestamps are valid. Any malformed
    timestamp observed after the earliest closing receipt fails closed.

    Args:
        session: Caller-owned snapshot or fenced write transaction.
        scope: Live wallet, exchange and mode scope of the native ledger.
        intervals: Certified historical intervals with their original closing clocks.

    Returns:
        True when any late Spot posting or invalid native timestamp contradicts coverage.
    """
    if not intervals:
        return False
    ordered = sorted(intervals, key=lambda item: item.terminal_started_at)
    dialect = session.get_bind().dialect.name
    if dialect == "postgresql":
        return await _postgresql_intervals_have_late_postings(session, scope, ordered)
    started_times = [item.terminal_started_at for item in ordered]
    prefix_max_end: list[Decimal] = []
    running_max = ordered[0].end
    for item in ordered:
        running_max = max(running_max, item.end)
        prefix_max_end.append(running_max)
    rows = (await session.execute(_later_postings_since(scope, started_times[0]))).all()
    suspect_observations: set[str] = set()
    for ledger_time, ledger_type, subtype, aclass, started_at, observation_id in rows:
        if len(ledger_time) > 64 or _TIME_LEXEME.fullmatch(ledger_time) is None:
            suspect_observations.add(observation_id)
            continue
        if is_derivatives_ledger_result(ledger_type, subtype, aclass):
            continue
        if _posting_hits_any_interval(
            ordered, started_times, prefix_max_end, started_at, Decimal(ledger_time)
        ):
            suspect_observations.add(observation_id)
    if not suspect_observations:
        return False
    return await _any_native_cursor_receipt(session, scope, suspect_observations, dialect)


async def margin_cash_has_late_postings(
    session: AsyncSession,
    opening: MarginCashCutLineage,
    closing: MarginCashCutLineage,
    terminal: VenueLedgerWindowObservation,
) -> bool:
    """Check whether a later native pass first observed a posting in the cash interval.

    Use the original stored observation rather than the newest receipt's page
    membership. Compare ledger timestamps as decimals, and fail closed when a
    later in-scope posting has a malformed timestamp.

    Args:
        session: Caller-owned snapshot or fenced write transaction.
        opening: Validated opening cut supplying the exclusive native wire start.
        closing: Validated closing cut supplying the inclusive cutoff.
        terminal: Exact stored terminal receipt of the closing cut.

    Returns:
        True if a new posting or malformed timestamp invalidates the interval.
    """
    return await margin_cash_interval_has_late_postings(
        session, terminal, start=opening.terminal_receipt.window_start, end=closing.cutoff
    )


async def margin_cash_interval_has_late_postings(
    session: AsyncSession,
    terminal: VenueLedgerWindowObservation,
    *,
    start: int | Decimal,
    end: Decimal,
    include_start: bool = False,
) -> bool:
    """Detect late native Spot ledger evidence within one already certified interval.

    Futures-wallet result postings do not move Spot cash and cannot invalidate a
    certified Spot interval when their timestamps are valid.

    Args:
        session: Caller-owned snapshot or fenced write transaction.
        terminal: Exact closing native receipt identifying the ledger scope and earlier read.
        start: Historical opening wire second or original dated witness time.
        end: Inclusive native cutoff of the historical closing receipt.
        include_start: Include the exact witness instant in a dated loan interval.

    Returns:
        True when a late Spot posting or an invalid native timestamp contradicts coverage.
    """
    scope = CertifiedNativeScope(terminal.wallet_public_id, terminal.exchange, terminal.mode)
    interval = CertifiedNativeInterval(
        terminal_started_at=terminal.started_at,
        start=Decimal(start),
        end=end,
        include_start=include_start,
    )
    return await margin_cash_intervals_have_late_postings(session, scope, (interval,))
