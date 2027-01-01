"""Store the funding that Kraken's account log proved for the rounds of the futures keeper.

There is one row per round, and it holds the last proven reading with every single booking.
It is no part of the keeper's journal. The loop never reads it, so a damaged row can't keep
it from closing a position.

A complete reading is final. Every other one gives way to a later one, never to an older
one that arrives late. A failed reading stores nothing, so the last proven one stays, with
its time and the part of the log that it covers.
"""

from collections.abc import Collection
from datetime import datetime
from decimal import Decimal
from typing import TypedDict
from typing import cast

from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingReadingStatus
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.json_types import JsonObject
from snapper.data.futures_target_keeper_store import KeeperRepository
from snapper.data.models import FuturesKeeperRoundFunding


class _Posting(TypedDict):
    """One booking in the JSON column."""

    id: int
    booked_at: str
    amount_usd: str


def _to_json(posting: FundingPosting) -> _Posting:
    """Write a booking with its exact amount."""
    return {
        "id": posting.posting_id,
        "booked_at": posting.booked_at.isoformat(),
        "amount_usd": format(posting.amount_usd, "f"),
    }


def _from_json(stored: JsonObject) -> FundingPosting:
    """Read a booking back."""
    posting = cast(_Posting, stored)
    return FundingPosting(
        posting["id"],
        datetime.fromisoformat(posting["booked_at"]),
        Decimal(posting["amount_usd"]),
    )


def _to_reading(row: FuturesKeeperRoundFunding) -> RoundFunding:
    """Turn a row back into the reading that it holds."""
    postings = None if row.postings is None else tuple(map(_from_json, row.postings))
    return RoundFunding(
        round_public_id=row.round_public_id,
        wallet_public_id=row.wallet_public_id,
        instrument=row.instrument,
        account_digest=row.account_digest,
        verdict=FundingVerdict(cast(FundingReadingStatus, row.status), row.reason, postings),
        covered_from=row.covered_from,
        covered_until=row.covered_until,
        observed_at=row.observed_at,
    )


async def store_round_funding(repository: KeeperRepository, reading: RoundFunding) -> bool:
    """Keep a reading and commit, unless a later or a complete one is stored already.

    Args:
        repository: Database of the readings.
        reading: What Kraken's account log proved.

    Returns:
        True if the reading is stored now.
    """
    model = FuturesKeeperRoundFunding
    verdict = reading.verdict
    funding = verdict.funding_usd
    values = {
        "account_digest": reading.account_digest,
        "status": verdict.status,
        "reason": verdict.reason,
        "funding_usd": None if funding is None else format(funding, "f"),
        "postings": None if verdict.postings is None else list(map(_to_json, verdict.postings)),
        "covered_from": reading.covered_from,
        "covered_until": reading.covered_until,
        "observed_at": reading.observed_at,
    }
    async with repository.session() as session:
        insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
        statement = insert(model).values(
            round_public_id=reading.round_public_id,
            wallet_public_id=reading.wallet_public_id,
            instrument=reading.instrument,
            **values,
        )
        stored = await session.scalar(
            statement.on_conflict_do_update(
                index_elements=[model.round_public_id],
                set_={name: statement.excluded[name] for name in values},
                where=and_(
                    model.status != "complete",
                    statement.excluded.observed_at > model.observed_at,
                ),
            ).returning(model.round_public_id)
        )
        await session.commit()
    return stored is not None


async def load_round_fundings(
    repository: KeeperRepository, round_public_ids: Collection[str]
) -> dict[str, RoundFunding]:
    """Read the last proven reading of some rounds. Nothing is written.

    Args:
        repository: Database of the readings.
        round_public_ids: Client order IDs of the first opening orders.

    Returns:
        The readings by round. A round without one is missing.
    """
    if not round_public_ids:
        return {}
    model = FuturesKeeperRoundFunding
    async with repository.session() as session:
        rows = await session.scalars(
            select(model).where(model.round_public_id.in_(round_public_ids))
        )
        return {row.round_public_id: _to_reading(row) for row in rows}
