"""Detect newly discovered native ledger postings inside a certified cash interval."""

import re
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


def _later_postings(
    terminal: VenueLedgerWindowObservation, dialect: str
) -> Select[str, str, str, str]:
    """Select only first observations from later native passes of the same ledger."""
    entry = VenueLedgerEntry
    receipt = VenueLedgerWindowObservation
    document = (
        cast(receipt.pages_json, JSON)
        if dialect == "postgresql"
        else type_coerce(receipt.pages_json, JSON)
    )
    return (
        select(entry.ledger_time_text, entry.ledger_type, entry.subtype, entry.aclass)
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
            entry.wallet_public_id == terminal.wallet_public_id,
            entry.exchange == terminal.exchange,
            entry.mode == terminal.mode,
            receipt.started_at > terminal.started_at,
            document["format"].as_string() == _NATIVE_FORMAT,
        )
    )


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
    statement = _later_postings(terminal, session.get_bind().dialect.name)
    rows = await session.stream(statement.execution_options(yield_per=128))
    try:
        async for text, ledger_type, subtype, aclass in rows:
            if len(text) > 64 or _TIME_LEXEME.fullmatch(text) is None:
                return True
            if is_derivatives_ledger_result(ledger_type, subtype, aclass):
                continue
            stamp = Decimal(text)
            if stamp <= end and (start < stamp or (include_start and start == stamp)):
                return True
        return False
    finally:
        await rows.close()
