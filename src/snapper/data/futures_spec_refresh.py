"""Read the Kraken Futures refresh scope and coordinate a single scheduled fetch."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from threading import Lock
from typing import Final
from typing import cast

from sqlalchemy import and_
from sqlalchemy import case
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import text

from snapper.core.types import AliasChannelEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import InstrumentKindEnum
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _current_futures_quantity_interpretation
from snapper.data.repository import where_active

_VENUE: Final = ExchangeEnum.KRAKEN_FUTURES
_REFRESH_LEASE = text(
    "SELECT pg_try_advisory_xact_lock(hashtext('snapper.spec_refresh'), hashtext(:venue))"
)
_LOCAL_REFRESH_LOCK: Final = Lock()


async def futures_refresh_scope(repository: Repository) -> tuple[bool, frozenset[str]]:
    """Find active live credentials and nonflat Futures positions without reading keys.

    Args:
        repository: Database containing current wallet, instrument, and position revisions.

    Returns:
        Whether a real wallet has a Kraken Futures API key, and the IDs of open Futures instruments.
    """
    credential = (
        select(WalletCredential.public_id)
        .join(Wallet, Wallet.public_id == WalletCredential.wallet_public_id)
        .where(
            where_current_revision(Wallet.known_to),
            Wallet.is_paper.is_(False),
            where_current_revision(WalletCredential.known_to),
            WalletCredential.exchange == _VENUE,
            WalletCredential.credential_type == "api_key_secret",
        )
    )
    positions = (
        select(Position.instrument_public_id)
        .join(Instrument, Instrument.public_id == Position.instrument_public_id)
        .where(
            where_current_revision(Position.known_to),
            Position.mode == ExecutionModeEnum.LIVE,
            Position.quantity != 0,
            where_current_revision(Instrument.known_to),
            Instrument.exchange == _VENUE,
        )
        .distinct()
    )
    async with cast(SQLAlchemyRepository, repository).session() as session:
        has_credential = await session.scalar(select(credential.exists()))
        instrument_ids = await session.scalars(positions)
        return has_credential is True, frozenset(instrument_ids)


async def known_futures_spec_ids(repository: Repository) -> frozenset[str]:
    """List current, nonexpired Kraken Futures contracts refreshable by their WS alias.

    Args:
        repository: Database containing instruments, specifications, and symbol aliases.

    Returns:
        IDs with a current WS alias and a certified active perpetual or future specification.
    """
    now = datetime.now(UTC)
    ws_alias = (
        select(SymbolAlias.public_id)
        .join(Symbol, Symbol.public_id == SymbolAlias.symbol_public_id)
        .where(
            SymbolAlias.symbol_public_id == Instrument.symbol_public_id,
            SymbolAlias.exchange == _VENUE,
            SymbolAlias.channel == AliasChannelEnum.WS,
            *where_active(Symbol, now),
            *where_active(SymbolAlias, now),
        )
        .exists()
    )
    instruments = (
        select(Instrument.public_id)
        .join(InstrumentSpec, InstrumentSpec.instrument_public_id == Instrument.public_id)
        .where(
            Instrument.exchange == _VENUE,
            where_current_revision(Instrument.known_to),
            *where_active(Instrument, now),
            where_current_revision(InstrumentSpec.known_to),
            InstrumentSpec.status == "active",
            InstrumentSpec.unit_certified.is_(True),
            InstrumentSpec.spec_observed_at.is_not(None),
            InstrumentSpec.instrument_kind.in_(
                (InstrumentKindEnum.PERPETUAL, InstrumentKindEnum.FUTURE)
            ),
            or_(InstrumentSpec.expiry_at.is_(None), InstrumentSpec.expiry_at > now),
            ws_alias,
        )
    )
    async with cast(SQLAlchemyRepository, repository).session() as session:
        return frozenset(await session.scalars(instruments))


async def futures_spec_observation_times(
    repository: Repository, ids: frozenset[str]
) -> dict[str, datetime | None]:
    """Read effective observation times from the exact current specification versions.

    An observation span must match the instrument, spec public ID, and spec revision timestamp.
    Uncertified or superseded quantity evidence and missing original observations cannot vouch
    for a refresh. Certified, spanless specs fall back to their stored observation time.

    Args:
        repository: Database holding specifications and observations.
        ids: Kraken Futures instrument IDs to check.

    Returns:
        Observation times keyed by instrument ID, or None without usable evidence. IDs without
        a current spec are absent.
    """
    if not ids:
        return {}
    latest = (
        select(func.max(InstrumentSpecObservationSpan.last_observed_at))
        .where(
            InstrumentSpecObservationSpan.instrument_public_id
            == InstrumentSpec.instrument_public_id,
            InstrumentSpecObservationSpan.spec_public_id == InstrumentSpec.public_id,
            InstrumentSpecObservationSpan.spec_timestamp == InstrumentSpec.timestamp,
        )
        .scalar_subquery()
    )
    observations = select(
        InstrumentSpec,
        case(
            (
                and_(
                    InstrumentSpec.unit_certified.is_(True),
                    InstrumentSpec.spec_observed_at.is_not(None),
                ),
                func.coalesce(latest, InstrumentSpec.spec_observed_at),
            )
        ),
    ).where(
        InstrumentSpec.instrument_public_id.in_(ids),
        where_current_revision(InstrumentSpec.known_to),
    )
    async with cast(SQLAlchemyRepository, repository).session() as session:
        return {
            spec.instrument_public_id: (
                observed_at
                if _current_futures_quantity_interpretation(
                    SQLAlchemyRepository._instrument_spec_row(spec)
                )
                else None
            )
            for spec, observed_at in await session.execute(observations)
        }


@asynccontextmanager
async def futures_spec_refresh_lease(repository: Repository) -> AsyncIterator[bool]:
    """Try the per-venue scheduler lease for a bounded Kraken Futures refresh.

    PostgreSQL releases the lease when the dedicated scheduler transaction ends. The catalog
    writer uses its own transaction and lock. SQLite coordinates tasks in the same API process.

    Args:
        repository: Database shared by the API coordinators.

    Yields:
        Whether this task owns the refresh lease.
    """
    if repository.dialect_name == "postgresql":
        async with cast(SQLAlchemyRepository, repository).session() as session, session.begin():
            yield await session.scalar(_REFRESH_LEASE, {"venue": _VENUE.value}) is True
        return

    acquired = _LOCAL_REFRESH_LOCK.acquire(blocking=False)
    try:
        yield acquired
    finally:
        if acquired:
            _LOCAL_REFRESH_LOCK.release()
