"""Store and read the records of the futures target keeper.

The table only grows. A record is identified by its order and its event, so storing one again
changes nothing. When two processes store the same order at the same time, only one of them
is told that its record is new, and only that one may send the order.
"""

from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import Literal
from typing import Protocol
from typing import TypedDict
from typing import cast
from uuid import UUID

from sqlalchemy import Table
from sqlalchemy import case
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPurpose
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSideEnum
from snapper.data.models import FuturesKeeperLossRound
from snapper.data.models import FuturesKeeperRecord

_CURRENT_DAYS: Final[timedelta] = timedelta(days=2)
"""How far back a round can have begun that isn't overdue yet, whatever its time zone."""


class KeeperRepository(Protocol):
    """The part of the repository that the store needs."""

    def session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Open a session.

        Returns:
            The asynchronous session context.
        """
        ...


class _Row(TypedDict):
    """The columns of one record."""

    client_order_id: str
    event: str
    wallet_public_id: str
    mode: str
    instrument: str
    trading_day: date
    round_number: int
    purpose: str
    attempt: int
    side: str
    size: str
    price: str | None
    fee: str | None
    reason: str
    ends_at: datetime | None
    happened_at: datetime
    recorded_at: datetime


def _to_row(record: KeeperRecord, recorded_at: datetime) -> _Row:
    """Write a record as columns. Amounts become text, so that they stay exact."""
    order = record.order
    return {
        "client_order_id": order.client_order_id,
        "event": record.event,
        "wallet_public_id": order.scope.wallet_public_id,
        "mode": order.scope.mode,
        "instrument": order.scope.instrument,
        "trading_day": order.trading_day,
        "round_number": order.round_number,
        "purpose": order.purpose,
        "attempt": order.attempt,
        "side": record.side,
        "size": str(record.size),
        "price": None if record.price is None else str(record.price),
        "fee": None if record.fee is None else str(record.fee),
        "reason": record.reason,
        "ends_at": record.ends_at,
        "happened_at": record.happened_at,
        "recorded_at": recorded_at,
    }


def _to_record(row: FuturesKeeperRecord) -> KeeperRecord:
    """Read a record from its columns."""
    scope = KeeperScope(row.wallet_public_id, cast(KeeperMode, row.mode), row.instrument)
    purpose = cast(KeeperPurpose, row.purpose)
    return KeeperRecord(
        order=KeeperOrder(scope, row.trading_day, row.round_number, purpose, row.attempt),
        event=row.event,
        side=TradeSideEnum(row.side),
        size=Decimal(row.size),
        happened_at=row.happened_at,
        price=None if row.price is None else Decimal(row.price),
        fee=None if row.fee is None else Decimal(row.fee),
        reason=row.reason,
        ends_at=row.ends_at,
    )


def _by_scope(rows: Iterable[FuturesKeeperRecord]) -> dict[KeeperScope, list[KeeperRecord]]:
    """Read records from their columns, separate for each wallet, mode and contract."""
    found: dict[KeeperScope, list[KeeperRecord]] = {}
    for row in rows:
        record = _to_record(row)
        found.setdefault(record.order.scope, []).append(record)
    return found


async def store_records(repository: KeeperRepository, records: Sequence[KeeperRecord]) -> int:
    """Store the records that are not stored yet, and commit.

    Args:
        repository: Database of the records.
        records: Records to store, at least one.

    Returns:
        How many of them were new.
    """
    async with repository.session() as session:
        if session.get_bind().dialect.name == "postgresql":
            await lock_keeper_journal(session, "ROW EXCLUSIVE")
        new = await insert_keeper_records(session, records)
        await session.commit()
    return new


async def lock_keeper_journal(
    session: AsyncSession, mode: Literal["SHARE", "ROW EXCLUSIVE"]
) -> None:
    """Lock the PostgreSQL journal without waiting behind a conflicting transaction."""
    connection = (await session.connection()).sync_connection
    assert connection is not None
    names = connection.dialect.identifier_preparer
    schema = connection.schema_for_object(cast(Table, FuturesKeeperRecord.__table__))
    table = names.quote(FuturesKeeperRecord.__tablename__)
    qualified = f"{names.quote_schema(schema)}.{table}" if schema is not None else table
    await session.execute(text(f"LOCK TABLE {qualified} IN {mode} MODE NOWAIT"))


async def insert_keeper_records(session: AsyncSession, records: Sequence[KeeperRecord]) -> int:
    """Insert new keeper records in the caller's transaction.

    Args:
        session: Session that owns the transaction.
        records: Records to store, at least one.

    Returns:
        How many of them were new.
    """
    recorded_at = datetime.now(UTC)
    insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
    statement = (
        insert(FuturesKeeperRecord)
        .values([_to_row(record, recorded_at) for record in records])
        .on_conflict_do_nothing(index_elements=["client_order_id", "event"])
        .returning(FuturesKeeperRecord.event)
    )
    return len((await session.scalars(statement)).all())


async def load_records(
    repository: KeeperRepository, mode: KeeperMode
) -> dict[KeeperScope, list[KeeperRecord]]:
    """Read everything the keeper has ever recorded in one mode.

    Args:
        repository: Database of the records.
        mode: ``live`` or ``dry_run``.

    Returns:
        The records per wallet and contract, oldest first.
    """
    query = (
        select(FuturesKeeperRecord)
        .where(FuturesKeeperRecord.mode == mode)
        .order_by(FuturesKeeperRecord.happened_at)
    )
    async with repository.session() as session:
        rows = (await session.scalars(query)).all()
    return _by_scope(rows)


async def load_wallet_records(
    repository: KeeperRepository,
    wallet_public_ids: Collection[str] | None,
    since: date,
    mode: KeeperMode | None = None,
    *,
    as_of: datetime | None = None,
) -> dict[KeeperScope, list[KeeperRecord]]:
    """Read the records of some wallets whose rounds began on or after a day, for display.

    It only reads and takes no lock, so it never holds up the loop. All orders of a round
    share its trading day, so the day bound never splits a round.

    Args:
        repository: Database of the records.
        wallet_public_ids: Wallets to read, or None for every wallet. An ID that is no UUID
            can't name a keeper wallet and is left out.
        since: First trading day to read.
        mode: ``live`` or ``dry_run``, or None for both.
        as_of: Optional upper bound on when evidence occurred and was recorded.

    Returns:
        The records per wallet, mode and contract, oldest first.
    """
    query = select(FuturesKeeperRecord).where(FuturesKeeperRecord.trading_day >= since)
    if wallet_public_ids is not None:
        wanted = sorted(_canonical_wallets(wallet_public_ids))
        if not wanted:
            return {}
        query = query.where(FuturesKeeperRecord.wallet_public_id.in_(wanted))
    if mode is not None:
        query = query.where(FuturesKeeperRecord.mode == mode)
    if as_of is not None:
        query = query.where(
            FuturesKeeperRecord.happened_at <= as_of, FuturesKeeperRecord.recorded_at <= as_of
        )
    async with repository.session() as session:
        rows = (await session.scalars(query.order_by(FuturesKeeperRecord.happened_at))).all()
    return _by_scope(rows)


def _canonical_wallets(wallet_public_ids: Iterable[str]) -> set[str]:
    """Write wallet IDs the way the keeper stores them, and drop what is no UUID."""
    found: set[str] = set()
    for wallet in wallet_public_ids:
        try:
            found.add(str(UUID(wallet)))
        except ValueError:
            continue
    return found


async def first_keeper_pnl_gap(
    repository: KeeperRepository,
    wallet_public_id: str,
    since: datetime,
    until: datetime,
    as_of: datetime,
) -> datetime | None:
    """Find when a live keeper round would be missing from cumulative wallet P&L.

    Confirmed fills never appear in the ordinary execution ledger. Rounds closed
    before activation do not affect its cumulative return. A carried round or
    any confirmed fill since activation makes later results incomplete until the
    keeper is included. A recovered fill in the epoch also counts when the
    journal had already marked the round finished. The read uses only records
    known at the requested horizon.

    Args:
        repository: Database for the keeper journal.
        wallet_public_id: Exact wallet whose P&L is being read.
        since: Inclusive P&L activation instant.
        until: Inclusive effective time of the last requested point.
        as_of: Inclusive time at which the journal evidence was known.

    Returns:
        First affected instant, or ``None`` if there is no relevant keeper fill.
    """
    record = FuturesKeeperRecord
    filled = (record.event == ACCEPTED) | record.event.startswith(FILL_PREFIX)
    rounds = (
        select(
            func.min(case((filled, record.happened_at))).label("first_fill"),
            func.min(case((filled & (record.happened_at >= since), record.happened_at))).label(
                "first_epoch_fill"
            ),
            func.max(case((record.event == FINISHED, record.happened_at))).label("finished_at"),
        )
        .where(
            record.wallet_public_id == wallet_public_id,
            record.mode == "live",
            record.happened_at <= until,
            record.recorded_at <= as_of,
        )
        .group_by(record.instrument, record.trading_day, record.round_number)
        .subquery()
    )
    overlaps_activation = rounds.c.finished_at.is_(None) | (rounds.c.finished_at > since)
    query = select(
        func.min(case((overlaps_activation, rounds.c.first_fill), else_=rounds.c.first_epoch_fill))
    )
    async with repository.session() as session:
        first_fill = cast(datetime | None, await session.scalar(query))
    return None if first_fill is None else max(since, first_fill)


async def load_keeper_scope_rounds(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode
) -> tuple[KeeperRound, ...]:
    """Read all keeper rounds for one wallet and mode under the caller's fence.

    Args:
        session: The transaction performing the scoped loss reset.
        wallet_public_id: Canonical wallet identity.
        mode: Keeper mode, either live or dry run.

    Returns:
        Rounds reconstructed separately for each contract in the selected scope.
    """
    query = select(FuturesKeeperRecord).where(
        FuturesKeeperRecord.wallet_public_id == wallet_public_id,
        FuturesKeeperRecord.mode == mode,
    )
    rows = (await session.scalars(query)).all()
    return tuple(round_ for records in _by_scope(rows).values() for round_ in read_rounds(records))


async def load_keeper_fee_round(
    session: AsyncSession, opening: KeeperOrder
) -> tuple[KeeperRound | None, str | None]:
    """Read one journal round and its existing account binding for fee reporting.

    Args:
        session: Read session for the keeper journal and round evidence.
        opening: First opening order of the selected wallet, mode, contract and round.

    Returns:
        The reconstructed round and its account digest, when available.
    """
    scope = opening.scope
    query = select(FuturesKeeperRecord).where(
        FuturesKeeperRecord.wallet_public_id == scope.wallet_public_id,
        FuturesKeeperRecord.mode == scope.mode,
        FuturesKeeperRecord.instrument == scope.instrument,
        FuturesKeeperRecord.trading_day == opening.trading_day,
        FuturesKeeperRecord.round_number == opening.round_number,
    )
    rounds = read_rounds(_to_record(row) for row in (await session.scalars(query)).all())
    if not rounds:
        return None, None
    round_ = rounds[0]
    digest = await session.scalar(
        select(FuturesKeeperLossRound.account_digest).where(
            FuturesKeeperLossRound.wallet_public_id == scope.wallet_public_id,
            FuturesKeeperLossRound.mode == scope.mode,
            FuturesKeeperLossRound.round_public_id == round_.first.client_order_id,
        )
    )
    return round_, digest


async def load_current_rounds(
    session: AsyncSession, wallet_public_id: str, now: datetime
) -> tuple[KeeperRound, ...]:
    """Read the live rounds that can explain a position of the wallet.

    The caller brings the session, so that the rounds belong to the same snapshot as
    everything else that it reads. An overdue round explains nothing any more. Somebody has
    to hear about its position, even if the loop that should have closed it is dead. That's
    why older days aren't read at all. A broken record among them can't stop the caller.

    Args:
        session: Session of the caller.
        wallet_public_id: Wallet with the futures account, the way the database returns it.
        now: Current time.

    Returns:
        The rounds of all contracts that can hold something and are neither over nor overdue.
    """
    query = select(FuturesKeeperRecord).where(
        FuturesKeeperRecord.mode == "live",
        FuturesKeeperRecord.wallet_public_id == wallet_public_id,
        FuturesKeeperRecord.trading_day >= (now - _CURRENT_DAYS).date(),
    )
    rows = (await session.scalars(query)).all()
    return tuple(
        item
        for records in _by_scope(rows).values()
        for item in read_rounds(records)
        if item.possible and not item.is_over and not item.is_overdue(now)
    )
