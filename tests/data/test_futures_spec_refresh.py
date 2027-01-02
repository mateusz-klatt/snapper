"""Verify Kraken Futures refresh scope, versioned observations, and leases."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import AliasChannelEnum
from snapper.data.futures_spec_refresh import futures_refresh_scope
from snapper.data.futures_spec_refresh import futures_spec_observation_times
from snapper.data.futures_spec_refresh import futures_spec_refresh_lease
from snapper.data.futures_spec_refresh import known_futures_spec_ids
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.futures_spec_provenance import FUTURES_SPEC_ETL_VERSION
from snapper.infrastructure.exchanges.futures_spec_provenance import FUTURES_SPEC_SOURCE

_EARLY = datetime(2026, 12, 31, 4, tzinfo=UTC)
_REVISION = datetime(2026, 12, 31, 5, tzinfo=UTC)
_LATEST = datetime(2026, 12, 31, 6, tzinfo=UTC)
_CLOSED = datetime(2026, 12, 31, 7, tzinfo=UTC)
_FUTURES = "kraken_futures"


@pytest.fixture
async def repository() -> AsyncIterator[SQLAlchemyRepository]:
    """Use isolated tables so the scope checks do not depend on seed data."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:", caller_disposes=True)
    async with repo.engine.begin() as connection:
        await connection.run_sync(
            Base.metadata.create_all,
            tables=[
                Base.metadata.tables[model.__tablename__]
                for model in (
                    Wallet,
                    WalletCredential,
                    Symbol,
                    SymbolAlias,
                    Instrument,
                    InstrumentSpec,
                    InstrumentSpecObservationSpan,
                    Position,
                )
            ],
        )
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _revision(
    *, known_to: datetime = KNOWN_TO_MAX, timestamp: datetime = _REVISION
) -> dict[str, object]:
    """Build metadata for an independent SCD2 revision."""
    return {
        "public_id": str(uuid4()),
        "session_id": str(uuid4()),
        "sequence_id": 1,
        "timestamp": timestamp,
        "known_to": known_to,
    }


def _instrument(exchange: str = _FUTURES, *, known_to: datetime = KNOWN_TO_MAX) -> Instrument:
    """Build a market instrument with a distinct catalog identity."""
    return Instrument(
        symbol_public_id=str(uuid4()), exchange=exchange, **_revision(known_to=known_to)
    )


def _specification(
    instrument: Instrument,
    *,
    kind: str = "perpetual",
    expiry: datetime | None = None,
    status: str = "active",
    certified: bool = True,
) -> InstrumentSpec:
    """Build a contract version with an observation and explicit unit certification."""
    return InstrumentSpec(
        instrument_public_id=instrument.public_id,
        instrument_kind=kind,
        expiry_at=expiry,
        status=status,
        contract_size=Decimal(1),
        quantity_unit="contract_count",
        native_order_quantity_unit="contract_count",
        spec_source=FUTURES_SPEC_SOURCE,
        spec_version=f"{FUTURES_SPEC_ETL_VERSION}:test",
        spec_observed_at=_REVISION,
        unit_certified=certified,
        **_revision(),
    )


def _symbol(instrument: Instrument, *, known_to: datetime = KNOWN_TO_MAX) -> Symbol:
    """Build the catalog symbol matching an instrument's identity."""
    return Symbol(
        native_symbol=uuid4().hex,
        base="BTC",
        quote="USD",
        created_at=_REVISION,
        **(_revision(known_to=known_to) | {"public_id": instrument.symbol_public_id}),
    )


def _alias(
    instrument: Instrument,
    *,
    channel: AliasChannelEnum = AliasChannelEnum.WS,
    exchange: str = _FUTURES,
    known_to: datetime = KNOWN_TO_MAX,
) -> SymbolAlias:
    """Build one version of a Kraken Futures WS alias or another requested alias."""
    return SymbolAlias(
        symbol_public_id=instrument.symbol_public_id,
        exchange=exchange,
        channel=channel,
        exchange_symbol=uuid4().hex,
        created_at=_REVISION,
        **_revision(known_to=known_to),
    )


@pytest.mark.parametrize(
    "case",
    (
        (False, KNOWN_TO_MAX, _FUTURES, "api_key_secret", KNOWN_TO_MAX, True),
        (True, KNOWN_TO_MAX, _FUTURES, "api_key_secret", KNOWN_TO_MAX, False),
        (False, _CLOSED, _FUTURES, "api_key_secret", KNOWN_TO_MAX, False),
        (False, KNOWN_TO_MAX, "kraken", "api_key_secret", KNOWN_TO_MAX, False),
        (False, KNOWN_TO_MAX, _FUTURES, "rsa_pem", KNOWN_TO_MAX, False),
        (False, KNOWN_TO_MAX, _FUTURES, "api_key_secret", _CLOSED, False),
    ),
)
async def test_scope_accepts_only_live_futures_api_keys(
    repository: SQLAlchemyRepository,
    case: tuple[bool, datetime, str, str, datetime, bool],
) -> None:
    """Apply live wallet eligibility directly to current credential metadata.

    Given: One wallet and a credential with an intentionally unusable payload.
    When: The refresh scope reads the database.
    Then: Only the current real-wallet Kraken Futures API key enables refresh.
    """
    paper, wallet_end, venue, kind, credential_end, expected = case
    wallet = Wallet(label="Test wallet", is_paper=paper, **_revision(known_to=wallet_end))
    credential = WalletCredential(
        wallet_public_id=wallet.public_id,
        exchange=venue,
        credential_type=kind,
        encrypted_payload="Unused in refresh eligibility",
        **_revision(known_to=credential_end),
    )
    async with repository.session() as session:
        session.add_all((wallet, credential))
        await session.commit()

    assert await futures_refresh_scope(repository) == (expected, frozenset())


async def test_scope_deduplicates_current_nonflat_live_futures_positions(
    repository: SQLAlchemyRepository,
) -> None:
    """Watch the open instruments regardless of their long or short exposure.

    Given: Open live long and short rows together with paper, flat, retired and Spot rows.
    When: The refresh scope reads the database.
    Then: Only the active venue's nonflat live instrument IDs are returned once.
    """
    long = _instrument()
    short = _instrument()
    flat = _instrument()
    paper = _instrument()
    retired_position = _instrument()
    retired_instrument = _instrument(known_to=_CLOSED)
    spot = _instrument("kraken")
    rows = (
        (long, "live", 2.0, KNOWN_TO_MAX),
        (long, "live", 3.0, KNOWN_TO_MAX),
        (short, "live", -1.0, KNOWN_TO_MAX),
        (flat, "live", 0.0, KNOWN_TO_MAX),
        (paper, "paper", 1.0, KNOWN_TO_MAX),
        (retired_position, "live", 1.0, _CLOSED),
        (retired_instrument, "live", 1.0, KNOWN_TO_MAX),
        (spot, "live", 1.0, KNOWN_TO_MAX),
    )
    async with repository.session() as session:
        session.add_all((long, short, flat, paper, retired_position, retired_instrument, spot))
        session.add_all(
            Position(
                instrument_public_id=instrument.public_id,
                wallet_public_id=str(uuid4()),
                mode=mode,
                quantity=quantity,
                realized_pnl=0.0,
                **_revision(known_to=known_to),
            )
            for instrument, mode, quantity, known_to in rows
        )
        await session.commit()

    assert await futures_refresh_scope(repository) == (
        False,
        frozenset((long.public_id, short.public_id)),
    )


async def test_wildcard_scope_excludes_expired_inactive_and_uncertified_specs(
    repository: SQLAlchemyRepository,
) -> None:
    """Constrain wildcard refreshes to the active Futures catalog.

    Given: Current derivatives alongside expired, inactive, uncertified and Spot specs.
    When: Wildcard Futures IDs are read.
    Then: Only active, previously certified contracts on Kraken Futures survive.
    """
    contracts = (*(_instrument() for _ in range(5)), _instrument("kraken"))
    future = datetime(2099, 1, 1, tzinfo=UTC)
    definitions = (
        ("perpetual", None, "active", True),
        ("future", future, "active", True),
        ("future", _EARLY, "active", True),
        ("perpetual", None, "inactive", True),
        ("perpetual", None, "active", False),
        ("perpetual", None, "active", True),
    )
    async with repository.session() as session:
        session.add_all(contracts)
        session.add_all(_symbol(instrument) for instrument in contracts)
        session.add_all(_alias(instrument) for instrument in contracts)
        session.add_all(
            _specification(instrument, kind=kind, expiry=expiry, status=status, certified=certified)
            for instrument, (kind, expiry, status, certified) in zip(
                contracts, definitions, strict=True
            )
        )
        await session.commit()

    assert await known_futures_spec_ids(repository) == frozenset(
        (contracts[0].public_id, contracts[1].public_id)
    )


async def test_wildcard_scope_requires_current_futures_ws_alias(
    repository: SQLAlchemyRepository,
) -> None:
    """Leave delisted contracts out of the wildcard while retaining direct observations.

    Given: Certified contracts with current, missing, retired, or mismatched WS aliases.
    When: Wildcard Futures IDs and a named delisted contract's observation are read.
    Then: The wildcard uses only the active Kraken Futures WS identity, and the direct read works.
    """
    listed, delisted, retired, non_ws, other_venue, retired_symbol = (
        _instrument() for _ in range(6)
    )
    contracts = (listed, delisted, retired, non_ws, other_venue, retired_symbol)
    async with repository.session() as session:
        session.add_all(contracts)
        session.add_all(_specification(instrument) for instrument in contracts)
        session.add_all(_symbol(instrument) for instrument in contracts[:-1])
        session.add_all(
            (
                _symbol(retired_symbol, known_to=_CLOSED),
                _alias(listed),
                _alias(retired, known_to=_CLOSED),
                _alias(non_ws, channel=AliasChannelEnum.CCXT),
                _alias(other_venue, exchange="kraken"),
                _alias(retired_symbol),
            )
        )
        await session.commit()

    assert await known_futures_spec_ids(repository) == frozenset({listed.public_id})
    assert await futures_spec_observation_times(repository, frozenset({delisted.public_id})) == {
        delisted.public_id: _REVISION
    }


def _span(
    spec: InstrumentSpec, version_time: datetime, observed_at: datetime
) -> InstrumentSpecObservationSpan:
    """Build one observation with explicitly chosen version identity and time."""
    return InstrumentSpecObservationSpan(
        instrument_public_id=spec.instrument_public_id,
        spec_public_id=spec.public_id,
        spec_timestamp=version_time,
        spec_version=spec.spec_version,
        first_observed_at=observed_at,
        last_observed_at=observed_at,
        session_id=str(uuid4()),
        sequence_id=1,
    )


async def test_observation_times_use_matching_span_and_legacy_fallback(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the observation attached to the exact current specification revision.

    Given: Matching and historical spans, a certified spanless spec, and spans without certification.
    When: The batch read resolves latest observation times.
    Then: It preserves matching or legacy evidence only when the specification is certified.
    """
    observed, legacy, uncertified, unknown = (_instrument() for _ in range(4))
    observed_spec, legacy_spec = (_specification(instrument) for instrument in (observed, legacy))
    uncertified_spec = _specification(uncertified, certified=False)
    unknown_spec = InstrumentSpec(instrument_public_id=unknown.public_id, **_revision())
    async with repository.session() as session:
        session.add_all(
            (
                observed,
                legacy,
                uncertified,
                unknown,
                observed_spec,
                legacy_spec,
                uncertified_spec,
                unknown_spec,
                _span(observed_spec, _REVISION, _LATEST),
                _span(observed_spec, _EARLY, _CLOSED),
                _span(uncertified_spec, _REVISION, _CLOSED),
                _span(unknown_spec, _REVISION, _CLOSED),
            )
        )
        await session.commit()

    assert await futures_spec_observation_times(repository, frozenset()) == {}
    assert await futures_spec_observation_times(
        repository,
        frozenset(
            (
                observed.public_id,
                legacy.public_id,
                uncertified.public_id,
                unknown.public_id,
                str(uuid4()),
            )
        ),
    ) == {
        observed.public_id: _LATEST,
        legacy.public_id: _REVISION,
        uncertified.public_id: None,
        unknown.public_id: None,
    }


async def test_observation_times_reject_fresh_spans_for_unsupported_quantity_units(
    repository: SQLAlchemyRepository,
) -> None:
    """Use the reconciler's quantity interpretation with recent observations.

    Given: Freshly observed specs with current, superseded, or unsupported native units.
    When: The scheduler reads the exact current specification observations.
    Then: Unsupported specs remain due for refresh despite fresh matching spans.
    """
    vanilla, flexible, old_version, invalid_multiplier = (_instrument() for _ in range(4))
    contracts = (vanilla, flexible, old_version, invalid_multiplier)
    vanilla_spec, flexible_spec, old_spec, invalid_spec = (
        _specification(instrument) for instrument in contracts
    )
    vanilla_spec.contract_size = Decimal(2)
    flexible_spec.native_order_quantity_unit = "base_asset"
    old_spec.spec_version = "s2a-v2:test"
    invalid_spec.native_order_quantity_unit = "base_asset"
    invalid_spec.contract_size = Decimal(2)
    specs = (vanilla_spec, flexible_spec, old_spec, invalid_spec)
    now = datetime.now(UTC)
    async with repository.session() as session:
        session.add_all(contracts)
        session.add_all(specs)
        session.add_all(_span(spec, _REVISION, now) for spec in specs)
        await session.commit()

    assert await futures_spec_observation_times(
        repository, frozenset(instrument.public_id for instrument in contracts)
    ) == {
        vanilla.public_id: now,
        flexible.public_id: now,
        old_version.public_id: None,
        invalid_multiplier.public_id: None,
    }


async def test_sqlite_refresh_lease_skips_competitor_and_releases_after_cancellation(
    repository: SQLAlchemyRepository,
) -> None:
    """Release the local scheduling lease when the in-flight task is interrupted.

    Given: A refresh task holding the process-local SQLite lease.
    When: A competitor tries immediately and the first task is canceled.
    Then: The competitor skips the active attempt and a new attempt can acquire the lease.
    """
    started = asyncio.Event()

    async def hold() -> None:
        """Hold the lease until task teardown interrupts the pending refresh."""
        async with futures_spec_refresh_lease(repository) as acquired:
            assert acquired
            started.set()
            await asyncio.Future[None]()

    task = asyncio.create_task(hold())
    await started.wait()
    async with futures_spec_refresh_lease(repository) as acquired:
        assert not acquired
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    async with futures_spec_refresh_lease(repository) as acquired:
        assert acquired


@pytest.mark.parametrize("accepted", (True, False))
async def test_postgres_refresh_lease_uses_its_own_transaction(accepted: bool) -> None:
    """Request a nonblocking, venue-scoped PostgreSQL transaction lock.

    Given: A PostgreSQL scheduler connection and a successful or contended lease result.
    When: The refresh lease starts and exits.
    Then: The lease preserves the database decision and ends the scheduler transaction.
    """
    repo = MagicMock(spec=SQLAlchemyRepository, dialect_name="postgresql")
    session = MagicMock(spec=AsyncSession, scalar=AsyncMock(return_value=accepted))
    repo.session.return_value.__aenter__.return_value = session
    transaction = session.begin.return_value

    async with futures_spec_refresh_lease(repo) as acquired:
        assert acquired is accepted
        transaction.__aenter__.assert_awaited_once()
        transaction.__aexit__.assert_not_awaited()

    statement, parameters = session.scalar.await_args.args
    assert "pg_try_advisory_xact_lock(hashtext('snapper.spec_refresh'), hashtext(:venue))" in str(
        statement
    )
    assert parameters == {"venue": _FUTURES}
    transaction.__aexit__.assert_awaited_once_with(None, None, None)
