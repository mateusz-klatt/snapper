"""Write sparse, paired Kraken quote and funding observations."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from sqlalchemy import Table
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import tuple_
from sqlalchemy.dialects.postgresql import Insert as PostgresInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import Insert as SqliteInsert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.elements import Tuple

from snapper.data.models import MarketQuoteFundingSample
from snapper.data.repository import Repository

_TABLE = cast(Table, MarketQuoteFundingSample.__table__)
_PRUNE_BATCH_SIZE = 10_000


@dataclass(frozen=True, slots=True)
class QuoteFundingSample:
    """One venue's quote for an asset and UTC minute."""

    asset: str
    minute_at: datetime
    is_perpetual: bool
    received_at: datetime | None
    venue_at: datetime | None
    bid: float | None
    bid_size: float | None
    ask: float | None
    ask_size: float | None
    predicted_relative_funding: float | None = None
    next_funding_at: datetime | None = None
    funding_received_at: datetime | None = None
    funding_venue_at: datetime | None = None


def _observation_order(
    venue_at: ColumnElement[datetime | None], received_at: ColumnElement[datetime | None]
) -> Tuple:
    """Compare durable observations in the sampler's native-clock-first order.

    Args:
        venue_at: Nullable exchange clock of this observation.
        received_at: Local receipt clock of this observation.

    Returns:
        A SQL row value whose order prefers known exchange time and breaks ties by receipt.
    """
    return tuple_(venue_at.is_not(None), func.coalesce(venue_at, received_at), received_at)


def _sample_upsert(
    dialect: str, sample: QuoteFundingSample, *, funding: bool = False
) -> PostgresInsert | SqliteInsert:
    """Update only a strictly fresher observation in the supplied group.

    Args:
        dialect: Configured database dialect.
        sample: Minute observations from one feed.
        funding: Whether to write the funding group instead of the venue book.

    Returns:
        Insert or update statement for the supplied observation group.
    """
    prefix = "perp" if sample.is_perpetual else "spot"
    receive_column = "funding_received_at" if funding else f"{prefix}_received_at"
    venue_column = "funding_venue_at" if funding else f"{prefix}_venue_at"
    fields: dict[str, datetime | float | None]
    if funding:
        fields = {
            receive_column: sample.funding_received_at,
            venue_column: sample.funding_venue_at,
            "predicted_relative_funding": sample.predicted_relative_funding,
            "next_funding_at": sample.next_funding_at,
        }
    else:
        fields = {
            receive_column: sample.received_at,
            venue_column: sample.venue_at,
            f"{prefix}_bid": sample.bid,
            f"{prefix}_bid_size": sample.bid_size,
            f"{prefix}_ask": sample.ask,
            f"{prefix}_ask_size": sample.ask_size,
        }
    insert = pg_insert(_TABLE) if dialect == "postgresql" else sqlite_insert(_TABLE)
    statement = insert.values(asset=sample.asset, minute_at=sample.minute_at, **fields)
    stored_receipt = _TABLE.c[receive_column]
    existing = _observation_order(_TABLE.c[venue_column], stored_receipt)
    incoming = _observation_order(
        statement.excluded[venue_column], statement.excluded[receive_column]
    )
    return statement.on_conflict_do_update(
        index_elements=[_TABLE.c.minute_at, _TABLE.c.asset],
        set_={key: statement.excluded[key] for key in fields},
        where=or_(stored_receipt.is_(None), existing < incoming),
    )


async def write_quote_funding_samples(
    repository: Repository,
    samples: Sequence[QuoteFundingSample],
) -> None:
    """Persist each supplied observation group without modifying the others.

    Args:
        repository: Configured database session provider.
        samples: Observations ready for one bounded transaction.
    """
    if not samples:
        return
    dialect = repository.dialect_name
    async with repository.session() as session:
        for sample in sorted(samples, key=lambda entry: (entry.minute_at, entry.asset)):
            if sample.received_at is not None:
                await session.execute(_sample_upsert(dialect, sample))
            if sample.is_perpetual and sample.funding_received_at is not None:
                await session.execute(_sample_upsert(dialect, sample, funding=True))
        await session.commit()


async def prune_quote_funding_samples(repository: Repository, cutoff: datetime) -> None:
    """Delete a bounded batch of the oldest observations before the UTC cutoff.

    Args:
        repository: Configured database session provider.
        cutoff: Oldest sample that must remain available.
    """
    expired = (
        select(_TABLE.c.minute_at, _TABLE.c.asset)
        .where(_TABLE.c.minute_at < cutoff)
        .order_by(_TABLE.c.minute_at, _TABLE.c.asset)
        .limit(_PRUNE_BATCH_SIZE)
    )
    sample_key = tuple_(_TABLE.c.minute_at, _TABLE.c.asset)
    async with repository.session() as session:
        await session.execute(delete(_TABLE).where(sample_key.in_(expired)))
        await session.commit()
