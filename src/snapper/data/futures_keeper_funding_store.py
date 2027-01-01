"""Store the funding that Kraken's account log proved for the rounds of the futures keeper.

There is one row per round, and it holds the last proven reading with every single booking
and every confirmed execution.
It is no part of the keeper's journal. The loop never reads it, so a damaged row can't keep
it from closing a position.

A complete reading is final. Every other one gives way to a later one, but only if that one
was compared with exactly the stored row. So nothing that was proven gets lost when two
executors overlap. A failed reading stores nothing, so the last proven one stays, with its
time and the part of the log that it covers.

A row that can't be read counts as missing, so it hides neither the other rounds on the page
nor keeps them from being read. It stays until somebody looks at it.
"""

from collections.abc import Collection
from collections.abc import Iterable
from datetime import datetime
from decimal import Decimal
from typing import TypedDict
from typing import cast

from loguru import logger
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingReadingStatus
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.json_types import JsonObject
from snapper.core.types import TradeSideEnum
from snapper.data.futures_target_keeper_store import KeeperRepository
from snapper.data.models import FuturesKeeperRoundFunding


class _Posting(TypedDict):
    """One booking in the JSON column."""

    id: int
    booked_at: str
    amount_usd: str


class _Execution(TypedDict):
    """One execution in the JSON column."""

    id: str
    order_id: str
    side: str
    executed_at: str
    size: str
    price_usd: str
    fee_usd: str


def _number(stored: str) -> Decimal:
    """Read an exact amount, and refuse one that nobody can add up."""
    amount = Decimal(stored)
    if not amount.is_finite():
        raise ValueError("an amount isn't finite")
    return amount


def _moment(stored: str) -> datetime:
    """Read a time, and refuse one without a zone, which can't be compared with another."""
    moment = datetime.fromisoformat(stored)
    if moment.tzinfo is None:
        raise ValueError("a time has no zone")
    return moment


def _posting_to_json(posting: FundingPosting) -> _Posting:
    """Write a booking with its exact amount."""
    return {
        "id": posting.posting_id,
        "booked_at": posting.booked_at.isoformat(),
        "amount_usd": format(posting.amount_usd, "f"),
    }


def _posting_from_json(stored: JsonObject) -> FundingPosting:
    """Read a booking back."""
    posting = cast(_Posting, stored)
    return FundingPosting(
        posting["id"], _moment(posting["booked_at"]), _number(posting["amount_usd"])
    )


def _execution_to_json(execution: RoundExecution) -> _Execution:
    """Write an execution with its exact amounts."""
    return {
        "id": execution.execution_id,
        "order_id": execution.order_id,
        "side": execution.side.value,
        "executed_at": execution.executed_at.isoformat(),
        "size": format(execution.size, "f"),
        "price_usd": format(execution.price_usd, "f"),
        "fee_usd": format(execution.fee_usd, "f"),
    }


def _execution_from_json(stored: JsonObject) -> RoundExecution:
    """Read an execution back."""
    execution = cast(_Execution, stored)
    return RoundExecution(
        execution_id=execution["id"],
        order_id=execution["order_id"],
        side=TradeSideEnum(execution["side"]),
        executed_at=_moment(execution["executed_at"]),
        size=_number(execution["size"]),
        price_usd=_number(execution["price_usd"]),
        fee_usd=_number(execution["fee_usd"]),
    )


def _to_reading(row: FuturesKeeperRoundFunding) -> RoundFunding:
    """Turn a row back into the reading that it holds, and check its sum."""
    postings, executions = row.postings, row.executions
    verdict = FundingVerdict(
        cast(FundingReadingStatus, row.status),
        row.reason,
        None if postings is None else tuple(map(_posting_from_json, postings)),
        None if executions is None else tuple(map(_execution_from_json, executions)),
    )
    if verdict.funding_usd != (None if row.funding_usd is None else _number(row.funding_usd)):
        raise ValueError("the bookings have another sum")
    return RoundFunding(
        round_public_id=row.round_public_id,
        wallet_public_id=row.wallet_public_id,
        instrument=row.instrument,
        account_digest=row.account_digest,
        verdict=verdict,
        covered_from=row.covered_from,
        covered_until=row.covered_until,
        observed_at=row.observed_at,
    )


def _readable(rows: Iterable[FuturesKeeperRoundFunding]) -> dict[str, RoundFunding]:
    """Turn rows back into readings, and leave out a damaged one."""
    found: dict[str, RoundFunding] = {}
    for row in rows:
        try:
            found[row.round_public_id] = _to_reading(row)
        except (ArithmeticError, LookupError, TypeError, ValueError) as error:
            name = type(error).__name__
            logger.warning("Futures funding: row {} is damaged: {}", row.round_public_id, name)
    return found


async def store_round_funding(
    repository: KeeperRepository, reading: RoundFunding, earlier: RoundFunding | None
) -> bool:
    """Keep a reading and commit, unless the stored row has changed in the meantime.

    Args:
        repository: Database of the readings.
        reading: What Kraken's account log proved.
        earlier: The stored reading that :meth:`RoundFunding.may_replace` allowed to
            replace, or None if the round had none.

    Returns:
        True if the reading is stored now. False if another executor was faster.
    """
    model, verdict = FuturesKeeperRoundFunding, reading.verdict
    funding, postings, executions = verdict.funding_usd, verdict.postings, verdict.executions
    values = {
        "account_digest": reading.account_digest,
        "status": verdict.status,
        "reason": verdict.reason,
        "funding_usd": None if funding is None else format(funding, "f"),
        "postings": None if postings is None else list(map(_posting_to_json, postings)),
        "executions": None if executions is None else list(map(_execution_to_json, executions)),
        "covered_from": reading.covered_from,
        "covered_until": reading.covered_until,
        "observed_at": reading.observed_at,
    }
    async with repository.session() as session:
        if earlier is None:
            is_postgresql = session.get_bind().dialect.name == "postgresql"
            stored = await session.scalar(
                (pg_insert if is_postgresql else sqlite_insert)(model)
                .values(
                    round_public_id=reading.round_public_id,
                    wallet_public_id=reading.wallet_public_id,
                    instrument=reading.instrument,
                    **values,
                )
                .on_conflict_do_nothing(index_elements=[model.round_public_id])
                .returning(model.round_public_id)
            )
        else:
            stored = await session.scalar(
                update(model)
                .where(
                    model.round_public_id == reading.round_public_id,
                    model.observed_at == earlier.observed_at,
                    model.status != "complete",
                )
                .values(**values)
                .returning(model.round_public_id)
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
        The readings by round. A round without a readable one is missing.
    """
    if not round_public_ids:
        return {}
    model = FuturesKeeperRoundFunding
    async with repository.session() as session:
        rows = await session.scalars(
            select(model).where(model.round_public_id.in_(round_public_ids))
        )
        return _readable(rows)
