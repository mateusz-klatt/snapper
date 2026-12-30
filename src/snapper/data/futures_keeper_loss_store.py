"""Store keeper loss episodes and unreadable-risk intervals behind an opening fence."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Literal
from typing import cast
from uuid import UUID

from sqlalchemy import delete
from sqlalchemy import literal
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import union_all
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.futures_target_keeper import KeeperMode
from snapper.data.models import FuturesKeeperLossTrip
from snapper.data.models import FuturesKeeperLossUnknown
from snapper.data.repository import Repository

_SCOPE_LOCK = text(
    "SELECT pg_advisory_xact_lock(hashtext('futures_keeper_loss'), hashtext(:scope))"
)


@dataclass(frozen=True, slots=True)
class KeeperLossTrip:
    """Immutable evidence of the first shared loss trip for one wallet and mode."""

    wallet_public_id: str
    mode: KeeperMode
    tripped_at: datetime
    result_usd: Decimal
    limit_usd: Decimal

    def __post_init__(self) -> None:
        """Validate the loss evidence and normalize its identity and clock.

        Raises:
            ValueError: If the identity, timestamp, or measured threshold is invalid.
        """
        object.__setattr__(self, "wallet_public_id", str(UUID(self.wallet_public_id)))
        if self.tripped_at.utcoffset() is None:
            raise ValueError("A keeper loss trip requires a timezone-aware timestamp")
        object.__setattr__(self, "tripped_at", self.tripped_at.astimezone(UTC))
        if not (self.limit_usd.is_finite() and self.result_usd.is_finite()):
            raise ValueError("A keeper loss trip requires finite amounts")
        if self.limit_usd <= 0 or self.result_usd.copy_negate() < self.limit_usd:
            raise ValueError("A keeper loss trip requires a result at or below its loss limit")


@dataclass(frozen=True, slots=True)
class KeeperLossState:
    """Loss trip, last explicit reset and unreadable-risk onset for one scope."""

    trip: KeeperLossTrip | None
    last_trip_at: datetime | None = None
    reset_at: datetime | None = None
    baseline_usd: Decimal = Decimal(0)
    unknown_since: datetime | None = None


@dataclass(frozen=True, slots=True)
class KeeperLossReset:
    """An explicit operator reset of one attributable loss trip."""

    wallet_public_id: str
    mode: KeeperMode
    tripped_at: datetime
    reset_at: datetime
    operator_public_id: str
    reason: str
    baseline_usd: Decimal


@dataclass(frozen=True, slots=True)
class KeeperLossNotice:
    """One current live keeper risk notice without account amounts."""

    wallet_public_id: str
    kind: Literal["trip", "unknown"]
    since: datetime


class KeeperLossResetError(ValueError):
    """The requested keeper loss reset is unsafe or no longer applies."""


async def lock_keeper_loss_scope(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode
) -> None:
    """Serialize a loss trip and opening claims for the same wallet and mode.

    The caller has already entered READ COMMITTED or reserved a SQLite write.
    The latter is sufficient to serialize both writers without an advisory lock.

    Args:
        session: Caller-owned write transaction.
        wallet_public_id: Identity of the futures keeper wallet.
        mode: Keeper mode, either live or dry run.
    """
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(_SCOPE_LOCK, {"scope": f"{UUID(wallet_public_id)}:{mode}"})


def _to_trip(row: FuturesKeeperLossTrip) -> KeeperLossTrip:
    """Recover an exact Decimal loss trip from its stored audit fields.

    Args:
        row: The durable trip row.

    Returns:
        The first loss trip of the row's wallet and mode.
    """
    return KeeperLossTrip(
        wallet_public_id=row.wallet_public_id,
        mode=cast(KeeperMode, row.mode),
        tripped_at=row.tripped_at,
        result_usd=Decimal(row.result_usd),
        limit_usd=Decimal(row.limit_usd),
    )


async def _latest_episode(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode, *, reset_only: bool = False
) -> FuturesKeeperLossTrip | None:
    """Read the highest episode clock in the requested scope."""
    query = select(FuturesKeeperLossTrip).where(
        FuturesKeeperLossTrip.wallet_public_id == wallet_public_id,
        FuturesKeeperLossTrip.mode == mode,
    )
    if reset_only:
        query = query.where(FuturesKeeperLossTrip.reset_at.is_not(None))
    return await session.scalar(query.order_by(FuturesKeeperLossTrip.tripped_at.desc()).limit(1))


async def read_keeper_loss_state(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode
) -> KeeperLossState:
    """Read the scoped loss episode and unknown-risk interval, propagating read failures.

    Args:
        session: Open database session.
        wallet_public_id: Identity of the futures keeper wallet.
        mode: Keeper mode, either live or dry run.

    Returns:
        The scoped loss state, including reset evidence and the effective realized baseline.
    """
    wallet = str(UUID(wallet_public_id))
    row = await _latest_episode(session, wallet, mode)
    unknown = await session.get(FuturesKeeperLossUnknown, (wallet, mode))
    unknown_since = None if unknown is None else unknown.since
    if row is None:
        return KeeperLossState(None, unknown_since=unknown_since)
    active = row.reset_at is None
    reset = await _latest_episode(session, wallet, mode, reset_only=True) if active else row
    return KeeperLossState(
        trip=_to_trip(row) if active else None,
        last_trip_at=row.tripped_at,
        reset_at=None if reset is None else reset.reset_at,
        baseline_usd=Decimal("0" if reset is None else reset.baseline_usd or "0"),
        unknown_since=unknown_since,
    )


async def insert_keeper_loss_trip(
    session: AsyncSession, trip: KeeperLossTrip, *, observed_reset_at: datetime | None = None
) -> KeeperLossTrip:
    """Insert a first current trip, or return the trip that already owns the scope.

    Args:
        session: Caller-owned transaction holding the wallet and mode fence.
        trip: The trip observed by the caller.
        observed_reset_at: Reset that established the baseline used for the loss observations.

    Returns:
        The active trip for the scope.

    Raises:
        KeeperLossResetError: If the proposed trip predates or used a different reset.
    """
    current = await _latest_episode(session, trip.wallet_public_id, trip.mode)
    if current is not None:
        if current.reset_at is None:
            return _to_trip(current)
        if trip.tripped_at <= current.reset_at:
            raise KeeperLossResetError("The loss observation predates the keeper's last reset")
    current_reset_at = None if current is None else current.reset_at
    if observed_reset_at != current_reset_at:
        raise KeeperLossResetError("The keeper's loss baseline changed during observation")
    insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
    statement = insert(FuturesKeeperLossTrip).values(
        wallet_public_id=trip.wallet_public_id,
        mode=trip.mode,
        tripped_at=trip.tripped_at,
        result_usd=str(trip.result_usd),
        limit_usd=str(trip.limit_usd),
    )
    await session.execute(statement.on_conflict_do_nothing())
    row = await session.get_one(
        FuturesKeeperLossTrip, (trip.wallet_public_id, trip.mode, trip.tripped_at)
    )
    return _to_trip(row)


async def store_keeper_loss_reset(session: AsyncSession, reset: KeeperLossReset) -> None:
    """Set reset evidence exactly once under the same loss-scope fence.

    Args:
        session: Caller-owned transaction holding the wallet and mode fence.
        reset: Authorized reset and its settled realized baseline.
    """
    query = (
        update(FuturesKeeperLossTrip)
        .where(
            FuturesKeeperLossTrip.wallet_public_id == reset.wallet_public_id,
            FuturesKeeperLossTrip.mode == reset.mode,
            FuturesKeeperLossTrip.tripped_at == reset.tripped_at,
            FuturesKeeperLossTrip.reset_at.is_(None),
        )
        .values(
            reset_at=reset.reset_at,
            reset_operator_public_id=reset.operator_public_id,
            reset_reason=reset.reason,
            baseline_usd=str(reset.baseline_usd),
        )
        .returning(FuturesKeeperLossTrip.tripped_at)
    )
    (await session.execute(query)).scalar_one()


async def write_keeper_loss_unknown(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode, since: datetime | None
) -> bool:
    """Start an unreadable-risk interval once, or clear it on recovery.

    Args:
        session: Caller-owned transaction holding the wallet and mode fence.
        wallet_public_id: The keeper wallet.
        mode: Live or dry-run keeper scope.
        since: First unreadable observation, or None to clear the interval.

    Returns:
        Whether the current interval actually changed.
    """
    wallet = str(UUID(wallet_public_id))
    if since is None:
        remove = (
            delete(FuturesKeeperLossUnknown)
            .where(
                FuturesKeeperLossUnknown.wallet_public_id == wallet,
                FuturesKeeperLossUnknown.mode == mode,
            )
            .returning(FuturesKeeperLossUnknown.wallet_public_id)
        )
        return await session.scalar(remove) is not None
    insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
    onset = (
        insert(FuturesKeeperLossUnknown)
        .values(wallet_public_id=wallet, mode=mode, since=since)
        .on_conflict_do_nothing()
        .returning(FuturesKeeperLossUnknown.wallet_public_id)
    )
    return await session.scalar(onset) is not None


async def list_keeper_loss_notices(
    repository: Repository, now: datetime
) -> tuple[KeeperLossNotice, ...]:
    """Project active live trips and unreadable intervals that have lasted five minutes.

    Args:
        repository: Configured read repository.
        now: Time against which notice eligibility is measured.

    Returns:
        The wallet, kind and first time of each qualifying live notice.
    """
    trips = select(
        FuturesKeeperLossTrip.wallet_public_id,
        literal("trip"),
        FuturesKeeperLossTrip.tripped_at,
    ).where(
        FuturesKeeperLossTrip.mode == "live",
        FuturesKeeperLossTrip.reset_at.is_(None),
        FuturesKeeperLossTrip.tripped_at <= now,
    )
    unknown = select(
        FuturesKeeperLossUnknown.wallet_public_id,
        literal("unknown"),
        FuturesKeeperLossUnknown.since,
    ).where(
        FuturesKeeperLossUnknown.mode == "live",
        FuturesKeeperLossUnknown.since <= now - timedelta(minutes=5),
    )
    async with repository.session() as session:
        rows = await session.execute(union_all(trips, unknown))
        return tuple(
            KeeperLossNotice(wallet, cast(Literal["trip", "unknown"], kind), since)
            for wallet, kind, since in rows
        )
