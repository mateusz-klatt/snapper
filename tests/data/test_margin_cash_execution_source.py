"""Exercise exact Kraken Spot cash execution evidence against the temporal schema."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.data.margin_cash_execution_source import MarginCashExecutionSourceError
from snapper.data.margin_cash_execution_source import load_margin_cash_execution_source
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol

_START = datetime(2026, 12, 29, tzinfo=UTC)
_AS_OF = _START + timedelta(minutes=5)
_NEXT = _AS_OF + timedelta(seconds=1)
_WALLET = "00000000-0000-7000-8000-000000000a01"
_ORDER = "00000000-0000-7000-8000-000000000a02"
_INSTRUMENT = "00000000-0000-7000-8000-000000000a03"
_SYMBOL = "00000000-0000-7000-8000-000000000a04"
_SESSION = "00000000-0000-7000-8000-000000000a05"
_UNRELATED_ID = "00000000-0000-7000-8000-000000000a06"


@pytest.fixture
async def session(tmp_path: Path) -> AsyncIterator[AsyncSession]:
    """Use isolated SQLite with the actual temporal tables and immutable execution guards.

    Args:
        tmp_path: Test-owned directory.

    Yields:
        Available session on the isolated database.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cash-source.db'}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(
                Base.metadata.create_all,
                tables=(
                    Symbol.__table__,
                    Instrument.__table__,
                    Order.__table__,
                    Execution.__table__,
                    ExecutionAnnulment.__table__,
                ),
            )
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


def _order(public_id: str = _ORDER, *, leverage: int | None = None) -> Order:
    """Build Kraken order lineage with explicit wallet and optional leverage."""
    return Order(
        public_id=public_id,
        instrument_public_id=_INSTRUMENT,
        wallet_public_id=_WALLET,
        mode="live",
        side="buy",
        order_type="limit",
        price=100.0,
        size=1.0,
        status="filled",
        leverage=leverage,
        created_at=_START,
        timestamp=_START,
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=1,
    )


def _lineage() -> tuple[Order, Instrument, Symbol]:
    """Create the exact active identities a local Spot fill must resolve through."""
    return (
        _order(),
        Instrument(
            public_id=_INSTRUMENT,
            symbol_public_id=_SYMBOL,
            exchange="kraken",
            timestamp=_START,
            known_to=KNOWN_TO_MAX,
            session_id=_SESSION,
            sequence_id=2,
        ),
        Symbol(
            public_id=_SYMBOL,
            native_symbol="BTC-EUR",
            base="BTC",
            quote="EUR",
            created_at=_START,
            timestamp=_START,
            known_to=KNOWN_TO_MAX,
            session_id=_SESSION,
            sequence_id=3,
        ),
    )


def _execution(sequence: int) -> Execution:
    """Write different float and raw amounts to expose any source substitution."""
    return Execution(
        public_id=str(uuid7()),
        order_public_id=_ORDER,
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        scope_sequence=sequence,
        exec_id=f"TABCDE-12345-{678900 + sequence}",
        trade_id=str(108590197 + sequence),
        side="buy",
        status="partial",
        price=1.0,
        size=1.0,
        fee=1.0,
        price_decimal="100.250",
        size_decimal="0.1250",
        counter_amount_decimal="12.5312500",
        fee_decimal="0.0300",
        fee_asset="EUR",
        numeric_provenance="venue_raw",
        timestamp=_START,
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=sequence,
    )


async def _load(
    session: AsyncSession, opening: int, closing: int
) -> tuple[LocalCashExecutionRow, ...]:
    """Read the requested live interval at the isolated fixture's knowledge time."""
    return await load_margin_cash_execution_source(
        session,
        wallet_public_id=_WALLET.upper(),
        opening_scope_sequence=opening,
        closing_scope_sequence=closing,
        as_of=_AS_OF,
    )


@pytest.mark.asyncio
async def test_exact_interval_preserves_raw_trade_evidence_and_historical_leverage(
    session: AsyncSession,
) -> None:
    """Load only the requested wallet, venue and mode in sequence order.

    Given: Two in-range Kraken Spot fills and copies in foreign scopes.
    When: Accessing an interval at the known order version before a later revision.
    Then: The receipt preserves refids, amount spellings, historical leverage and native
        trade identities, including missing native fields on the older fill.
    """
    order, instrument, symbol = _lineage()
    order.known_to = _NEXT
    order.leverage = 2
    order.exchange_order_id = "OABCDE-12345-678901"
    newer = _order()
    newer.timestamp = _NEXT
    newer.exchange_order_id = "OABCDE-12345-678902"
    legacy_order = _order(_UNRELATED_ID, leverage=2)
    legacy = _execution(2)
    legacy.order_public_id = legacy_order.public_id
    legacy.trade_id = None
    native = _execution(3)
    native.executed_at = _START - timedelta(seconds=1)
    foreign = _execution(2)
    foreign.wallet_public_id = str(uuid7())
    foreign.order_public_id = str(uuid7())
    paper = _execution(2)
    paper.mode = "paper"
    paper.order_public_id = str(uuid7())
    futures = _execution(2)
    futures.exchange = "kraken_futures"
    futures.order_public_id = str(uuid7())
    async with session.begin():
        session.add_all(
            [
                order,
                instrument,
                symbol,
                newer,
                legacy_order,
                native,
                _execution(1),
                legacy,
                _execution(4),
                foreign,
                paper,
                futures,
            ]
        )
        await session.flush()
        rows = await _load(session, 1, 3)
        assert await _load(session, 3, 3) == ()
    assert rows == tuple(
        LocalCashExecutionRow(
            wallet_public_id=_WALLET,
            exchange="kraken",
            mode="live",
            scope_sequence=sequence,
            instrument="BTC-EUR",
            refid=f"TABCDE-12345-{678900 + sequence}",
            side="buy",
            size_decimal="0.1250",
            counter_amount_decimal="12.5312500",
            fee_decimal="0.0300",
            fee_asset="EUR",
            numeric_provenance="venue_raw",
            leverage=2,
            venue_order_id=expected_order_id,
            trade_id=expected_trade_id,
            executed_at=expected_executed_at,
        )
        for sequence, expected_order_id, expected_trade_id, expected_executed_at in (
            (2, None, None, None),
            (3, "OABCDE-12345-678901", "108590200", _START - timedelta(seconds=1)),
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("closing", (2, 3))
async def test_missing_and_future_sequences_are_not_silently_dropped(
    session: AsyncSession, closing: int
) -> None:
    """Reject both an early gap and an interval truncated at its upper boundary.

    Given: A committed fill with a future knowledge time and a later visible sequence.
    When: Requesting either interval that includes the unseen first sequence.
    Then: No partial interval is returned.
    """
    future = _execution(2)
    future.timestamp = _NEXT
    async with session.begin():
        session.add_all([*_lineage(), future, _execution(3)])
        await session.flush()
        with pytest.raises(MarginCashExecutionSourceError, match="execution_gap"):
            await _load(session, 1, closing)


@pytest.mark.asyncio
@pytest.mark.parametrize("entity", (Order, Instrument, Symbol))
async def test_conflicting_historical_versions_are_ambiguous(
    session: AsyncSession, entity: type[Order] | type[Instrument] | type[Symbol]
) -> None:
    """Reject overlapping SCD2 identities instead of picking an arbitrary join match.

    Given: Two closed versions of the same logical order, instrument or symbol.
    When: Both physical versions cover the interval's decision clock.
    Then: The shared execution is refused as an ambiguous source.
    """
    lineage = _lineage()
    matching = next(row for row in lineage if isinstance(row, entity))
    overlapping = next(row for row in _lineage() if isinstance(row, entity))
    matching.known_to = _NEXT
    overlapping.known_to = _NEXT + timedelta(seconds=1)
    async with session.begin():
        session.add_all([*lineage, overlapping, _execution(1)])
        await session.flush()
        with pytest.raises(MarginCashExecutionSourceError, match="ambiguous_execution_lineage"):
            await _load(session, 0, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("position", "attribute", "value"),
    (
        (0, "public_id", _UNRELATED_ID),
        (0, "wallet_public_id", _UNRELATED_ID),
        (0, "mode", "paper"),
        (0, "side", "sell"),
        (1, "exchange", "kraken_futures"),
        (1, "public_id", _UNRELATED_ID),
        (2, "public_id", _UNRELATED_ID),
        (2, "native_symbol", "BTC/EUR"),
    ),
)
async def test_missing_or_foreign_lineage_is_not_cash_evidence(
    session: AsyncSession, position: int, attribute: str, value: str
) -> None:
    """Refuse broken order ownership, venue, or canonical instrument identity.

    Given: A persisted execution referencing incomplete or conflicting lineage.
    When: It falls inside the requested local cash interval.
    Then: The interval is refused without replacing the missing identity.
    """
    lineage = _lineage()
    setattr(lineage[position], attribute, value)
    async with session.begin():
        session.add_all([*lineage, _execution(1)])
        await session.flush()
        with pytest.raises(MarginCashExecutionSourceError, match="invalid_execution_lineage"):
            await _load(session, 0, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("attribute", "value", "reason"),
    (
        ("exec_id", None, "missing_trade_refid"),
        ("exec_id", "108590198", "missing_trade_refid"),
        ("exec_id", "OABCDE-12345-678901", "missing_trade_refid"),
        ("exec_id", "T1", "missing_trade_refid"),
        ("exec_id", "TABCDE-12345-678901 ", "missing_trade_refid"),
        ("fee_asset", "", "invalid_execution_fee_asset"),
        ("numeric_provenance", "legacy_float", "unproven_numeric_source"),
        ("numeric_provenance", None, "unproven_numeric_source"),
        ("counter_amount_decimal", None, "invalid_execution_decimal"),
        ("fee_decimal", "0.01e-1", "invalid_execution_decimal"),
        ("fee_decimal", "0" * 65, "invalid_execution_decimal"),
        ("size_decimal", "0", "invalid_execution_decimal"),
        ("counter_amount_decimal", "0", "invalid_execution_decimal"),
        ("price_decimal", "0", "invalid_execution_decimal"),
    ),
)
async def test_missing_or_invalid_native_source_is_rejected(
    session: AsyncSession, attribute: str, value: str | None, reason: str
) -> None:
    """Reject invalid values even when similarly named projections are populated.

    Given: A fill with a missing or invalid venue trade ID or amount.
    When: Its exact local cash source is requested.
    Then: The loader refuses before using a public trade ID or a stored float.
    """
    execution = _execution(1)
    setattr(execution, attribute, value)
    if execution.exec_id is None:
        execution.trade_id = "TABCDE-12345-678901"
    if execution.numeric_provenance is None:
        execution.price_decimal = execution.size_decimal = execution.fee_decimal = None
    async with session.begin():
        session.add_all([*_lineage(), execution])
        await session.flush()
        with pytest.raises(MarginCashExecutionSourceError, match=reason):
            await _load(session, 0, 1)


@pytest.mark.asyncio
async def test_one_native_trade_cannot_support_two_local_sequences(session: AsyncSession) -> None:
    """Reject an ambiguous trade identity even when both orders are valid.

    Given: The same native trade ID on two orders in the same wallet interval.
    When: Both executions are requested.
    Then: No ledger posting can be counted against both source rows.
    """
    other_order = _order(str(uuid7()))
    second = _execution(2)
    second.order_public_id = other_order.public_id
    second.exec_id = "TABCDE-12345-678901"
    async with session.begin():
        session.add_all([*_lineage(), other_order, _execution(1), second])
        await session.flush()
        with pytest.raises(MarginCashExecutionSourceError, match="duplicate_trade_refid"):
            await _load(session, 0, 2)


@pytest.mark.asyncio
async def test_a_committed_annulment_refuses_the_exact_cut(session: AsyncSession) -> None:
    """Prevent a cash certificate from using a repudiated execution sequence.

    Given: An execution and a committed repudiation of that exact execution identity.
    When: The local cash interval spans the corrected sequence.
    Then: The entire interval is refused.
    """
    execution = _execution(1)
    annulment = ExecutionAnnulment(
        target_execution_public_id=execution.public_id,
        target_execution_digest="0" * 64,
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        scope_sequence=1,
        correction_time=_NEXT,
        reason="unwitnessed_phantom",
        evidence_json='{"witness":"example"}',
        annulled_by_user_public_id=str(uuid7()),
        timestamp=_NEXT,
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=2,
    )
    async with session.begin():
        session.add_all([*_lineage(), execution, annulment])
    async with session.begin():
        with pytest.raises(MarginCashExecutionSourceError, match="annulled_execution"):
            await _load(session, 0, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("wallet", "boundary", "reason"),
    (
        ("bad-uuid", (0, 1, _AS_OF), "invalid_execution_wallet"),
        (_WALLET, (True, 1, _AS_OF), "invalid_execution_interval"),
        (_WALLET, (0, True, _AS_OF), "invalid_execution_interval"),
        (_WALLET, (-1, 1, _AS_OF), "invalid_execution_interval"),
        (_WALLET, (2, 1, _AS_OF), "invalid_execution_interval"),
        (_WALLET, (0, 2**63, _AS_OF), "invalid_execution_interval"),
        (_WALLET, (0, 1, _AS_OF.replace(tzinfo=None)), "invalid_execution_interval"),
    ),
)
async def test_invalid_cut_coordinates_are_refused(
    session: AsyncSession, wallet: str, boundary: tuple[int, int, datetime], reason: str
) -> None:
    """Validate the scope, watermarks and clock before reading rows.

    Given: An invalid wallet identity, numeric boundary or knowledge clock.
    When: The caller requests cash evidence for that interval.
    Then: The loader returns an explicit refusal reason.
    """
    opening, closing, as_of = boundary
    with pytest.raises(MarginCashExecutionSourceError, match=reason):
        await load_margin_cash_execution_source(
            session,
            wallet_public_id=wallet,
            opening_scope_sequence=opening,
            closing_scope_sequence=closing,
            as_of=as_of,
        )
