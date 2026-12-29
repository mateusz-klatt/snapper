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
from sqlalchemy import type_coerce
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.margin_cash_lineage_types import MarginCashCutLineage
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation

_NATIVE_FORMAT = "kraken_native_cursor_v1"
_TIME_LEXEME = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")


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
    scope: CertifiedNativeScope, started_after: datetime, dialect: str
) -> Select[str, str, str, str, datetime]:
    """Select first observations from later native passes after ``started_after``."""
    entry = VenueLedgerEntry
    receipt = VenueLedgerWindowObservation
    document = (
        cast(receipt.pages_json, JSON)
        if dialect == "postgresql"
        else type_coerce(receipt.pages_json, JSON)
    )
    return (
        select(
            entry.ledger_time_text,
            entry.ledger_type,
            entry.subtype,
            entry.aclass,
            receipt.started_at,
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
            document["format"].as_string() == _NATIVE_FORMAT,
        )
    )


def _later_postings(
    terminal: VenueLedgerWindowObservation, dialect: str
) -> Select[str, str, str, str, datetime]:
    """Select only first observations from later native passes of the same ledger."""
    scope = CertifiedNativeScope(terminal.wallet_public_id, terminal.exchange, terminal.mode)
    return _later_postings_since(scope, terminal.started_at, dialect)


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
    started_times = [item.terminal_started_at for item in ordered]
    prefix_max_end: list[Decimal] = []
    running_max = ordered[0].end
    for item in ordered:
        running_max = max(running_max, item.end)
        prefix_max_end.append(running_max)
    statement = _later_postings_since(scope, started_times[0], session.get_bind().dialect.name)
    rows = await session.stream(statement.execution_options(yield_per=256))
    try:
        async for text, ledger_type, subtype, aclass, started_at in rows:
            if len(text) > 64 or _TIME_LEXEME.fullmatch(text) is None:
                return True
            if is_derivatives_ledger_result(ledger_type, subtype, aclass):
                continue
            if _posting_hits_any_interval(
                ordered, started_times, prefix_max_end, started_at, Decimal(text)
            ):
                return True
        return False
    finally:
        await rows.close()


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
