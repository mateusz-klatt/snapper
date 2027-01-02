"""Read exact committed Kraken Spot execution evidence for a cash certificate."""

import re
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import where_current_revision

_AMOUNT = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_KRAKEN_SPOT_TRADE_REFID = re.compile(r"T[A-Z0-9]{5}-[A-Z0-9]{5}-[A-Z0-9]{6}")
_MAX_SCOPE_SEQUENCE = 2**63 - 1


class MarginCashExecutionSourceError(ValueError):
    """The local execution interval lacks the provenance a cash verdict requires."""


def _raw_amount(value: str | None) -> Decimal:
    """Validate the cash proof's supported lexeme without using a stored float."""
    if value is None or len(value) > 64 or _AMOUNT.fullmatch(value) is None:
        raise MarginCashExecutionSourceError("invalid_execution_decimal")
    return Decimal(value)


def _cash_row(
    execution: Execution, symbol: str, leverage: int | None, order_id: str | None
) -> LocalCashExecutionRow:
    """Keep Kraken's private trade reference and exact amounts from the raw fill."""
    if execution.numeric_provenance != "venue_raw":
        raise MarginCashExecutionSourceError("unproven_numeric_source")
    refid = execution.exec_id
    if refid is None or _KRAKEN_SPOT_TRADE_REFID.fullmatch(refid) is None:
        raise MarginCashExecutionSourceError("missing_trade_refid")
    if not execution.fee_asset or execution.fee_asset.strip() != execution.fee_asset:
        raise MarginCashExecutionSourceError("invalid_execution_fee_asset")
    size = _raw_amount(execution.size_decimal)
    cost = _raw_amount(execution.counter_amount_decimal)
    _raw_amount(execution.fee_decimal)
    price = execution.price_decimal
    if size <= 0 or cost <= 0 or (price is not None and _raw_amount(price) <= 0):
        raise MarginCashExecutionSourceError("invalid_execution_decimal")
    return LocalCashExecutionRow(
        wallet_public_id=execution.wallet_public_id,
        exchange=execution.exchange,
        mode=execution.mode,
        scope_sequence=execution.scope_sequence,
        instrument=symbol,
        refid=refid,
        side=execution.side,
        size_decimal=execution.size_decimal,
        counter_amount_decimal=execution.counter_amount_decimal,
        fee_decimal=execution.fee_decimal,
        fee_asset=execution.fee_asset,
        numeric_provenance=execution.numeric_provenance,
        leverage=leverage,
        venue_order_id=order_id,
        trade_id=execution.trade_id,
        executed_at=execution.executed_at,
    )


async def load_margin_cash_execution_source(
    session: AsyncSession,
    *,
    wallet_public_id: str,
    opening_scope_sequence: int,
    closing_scope_sequence: int,
    as_of: datetime,
) -> tuple[LocalCashExecutionRow, ...]:
    """Read one gap-free interval with temporal order and instrument lineage.

    A committed annulment invalidates a cash replay interval. Kraken ledger
    postings use the private execution reference stored in ``exec_id``.
    The caller must verify both signed ledger legs for each exact reference.

    Args:
        session: Caller-owned database session for the reconciliation scope.
        wallet_public_id: Wallet whose live Kraken executions belong to the cuts.
        opening_scope_sequence: Exclusive lower execution watermark.
        closing_scope_sequence: Inclusive upper execution watermark.
        as_of: Knowledge time for temporal lineage and the execution rows.

    Returns:
        Exactly the executions in the requested interval, ordered by sequence.

    Raises:
        MarginCashExecutionSourceError: The interval, source or its lineage is invalid.
    """
    try:
        wallet = str(UUID(wallet_public_id))
    except ValueError as exc:
        raise MarginCashExecutionSourceError("invalid_execution_wallet") from exc
    if not (
        type(opening_scope_sequence) is int
        and type(closing_scope_sequence) is int
        and 0 <= opening_scope_sequence <= closing_scope_sequence <= _MAX_SCOPE_SEQUENCE
        and as_of.utcoffset() is not None
    ):
        raise MarginCashExecutionSourceError("invalid_execution_interval")
    annulled = exists().where(
        or_(
            ExecutionAnnulment.target_execution_public_id == Execution.public_id,
            and_(
                ExecutionAnnulment.wallet_public_id == Execution.wallet_public_id,
                ExecutionAnnulment.exchange == Execution.exchange,
                ExecutionAnnulment.mode == Execution.mode,
                ExecutionAnnulment.scope_sequence == Execution.scope_sequence,
            ),
        )
    )
    result = await session.execute(
        select(
            Execution,
            Order.wallet_public_id,
            Order.mode,
            Order.side,
            Order.leverage,
            Order.exchange_order_id,
            Instrument.exchange,
            Symbol.native_symbol,
            Symbol.base,
            Symbol.quote,
            annulled,
        )
        .select_from(Execution)
        .outerjoin(
            Order,
            and_(
                Order.public_id == Execution.order_public_id,
                Order.timestamp <= as_of,
                Order.known_to > as_of,
            ),
        )
        .outerjoin(
            Instrument,
            and_(
                Instrument.public_id == Order.instrument_public_id,
                Instrument.timestamp <= as_of,
                Instrument.known_to > as_of,
            ),
        )
        .outerjoin(
            Symbol,
            and_(
                Symbol.public_id == Instrument.symbol_public_id,
                Symbol.timestamp <= as_of,
                Symbol.known_to > as_of,
            ),
        )
        .where(
            Execution.wallet_public_id == wallet,
            Execution.exchange == "kraken",
            Execution.mode == "live",
            Execution.scope_sequence > opening_scope_sequence,
            Execution.scope_sequence <= closing_scope_sequence,
            Execution.timestamp <= as_of,
            where_current_revision(Execution.known_to),
        )
        .order_by(Execution.scope_sequence)
    )
    records: list[LocalCashExecutionRow] = []
    seen_refids: set[str | None] = set()
    for sequence, row in enumerate(result, start=opening_scope_sequence + 1):
        (
            execution,
            order_wallet,
            order_mode,
            side,
            leverage,
            order_id,
            exchange,
            symbol,
            base,
            quote,
            is_annulled,
        ) = row
        if execution.scope_sequence < sequence:
            raise MarginCashExecutionSourceError("ambiguous_execution_lineage")
        if execution.scope_sequence > sequence:
            raise MarginCashExecutionSourceError("execution_gap")
        if is_annulled:
            raise MarginCashExecutionSourceError("annulled_execution")
        if not (
            order_wallet == wallet
            and order_mode == "live"
            and side == execution.side
            and exchange == "kraken"
            and base
            and quote
            and symbol == f"{base}-{quote}"
        ):
            raise MarginCashExecutionSourceError("invalid_execution_lineage")
        record = _cash_row(execution, symbol, leverage, order_id)
        if record.refid in seen_refids:
            raise MarginCashExecutionSourceError("duplicate_trade_refid")
        seen_refids.add(record.refid)
        records.append(record)
    if len(records) != closing_scope_sequence - opening_scope_sequence:
        raise MarginCashExecutionSourceError("execution_gap")
    return tuple(records)
