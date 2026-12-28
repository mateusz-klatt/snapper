"""What the database already holds for one venue, read at the start of an update.

A symbol update normally finds nothing new. Looking up every row on its own, and
locking it, took about 14 statements for each symbol. One run for Kraken Spot kept
its transaction open for two minutes, and a signal for one of those instruments
would have waited for the locked row.

An updater therefore reads the open rows of its venue in a few queries, right after
it has the catalog lock. A row that already says what the venue says is left alone,
without a query and without a lock. Everything else goes through the locked lookup,
which decides on what it finds there. So a stored row can spare work, but it never
leads to a write.

Specifications are different. An unchanged one still gets a new observation. That
belongs to one version, and other writers replace versions without the catalog lock.
So all specifications wait for the end of the update. One statement then locks them,
and each is compared with the version that is open at that time.

The rows belong to the updater's session. A version that this run closes is closed
here as well, because both are the same object.
"""

from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from itertools import batched
from itertools import zip_longest
from typing import Any
from typing import Final
from typing import cast

from loguru import logger
from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import insert
from sqlalchemy import literal
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.orm import Session as SyncSession

from snapper.core.types import ExchangeEnum
from snapper.data.instrument_spec_observation_spans import SpecObservationSpanTarget
from snapper.data.instrument_spec_observation_spans import SpecVersionKey
from snapper.data.instrument_spec_observation_spans import decide_observation_span_write
from snapper.data.instrument_spec_observation_spans import span_row_from_orm
from snapper.data.models import Base
from snapper.data.models import FundingRate
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TemporalMixin
from snapper.data.models import is_open_ended_version
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import InstrumentSpecInput
from snapper.data.repository import Scd2UpsertOutcome
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import _instrument_spec_values_equal
from snapper.data.repository import _spec_span_target
from snapper.data.repository import upsert_scd2_sync
from snapper.data.repository import where_open_version
from snapper.data.repository_types import InstrumentSpecObservationSpanRow

_SESSION_KEY: Final = "stored_symbol_catalog"
_SPECS_PER_STATEMENT: Final = 1_000

_NATURAL_KEYS: Final[Mapping[type[TemporalMixin], tuple[str, ...]]] = {
    Symbol: ("native_symbol",),
    SymbolAlias: ("symbol_public_id", "exchange", "channel"),
    SymbolExchangeCapability: ("symbol_public_id", "exchange"),
    Instrument: ("symbol_public_id", "exchange"),
    InstrumentOrderCapability: ("instrument_public_id", "exchange"),
}
"""Columns that name the one open row of an entity, in the order of its lookup key."""


@dataclass(frozen=True)
class SpecRevision:
    """What the venue says about one instrument, to be compared with what is stored.

    Attributes:
        instrument_public_id: Instrument of the specification.
        provenance: Session, sequence number and business time of the write.
        resolve_spec: Builds the wanted specification from the stored one.
    """

    instrument_public_id: str
    provenance: tuple[str, int, datetime]
    resolve_spec: Callable[[InstrumentSpec | None], InstrumentSpecInput]

    def write(self, session: SyncSession) -> None:
        """Compare and write this specification on its own, under its lock.

        Args:
            session: The updater transaction's session.
        """
        DatabaseRepository.revise_instrument_spec_from_locked_sync(
            session,
            self.instrument_public_id,
            self.provenance,
            self.resolve_spec,
            active_only=True,
        )


@dataclass(frozen=True)
class _StoredCatalog:
    """Open rows of one venue, and the specifications that wait for the end.

    Attributes:
        rows: Open rows by model and natural key.
        aliases: Open aliases by channel and venue string.
        rollover_rates: Open spot margin rollover rates by instrument, or None if this
            run has added some.
        revisions: What the venue has said about each instrument, in its order.
    """

    rows: dict[tuple[type[object], tuple[str, ...]], TemporalMixin] = field(default_factory=dict)
    aliases: dict[tuple[str, str], SymbolAlias] = field(default_factory=dict)
    rollover_rates: dict[str, list[FundingRate] | None] = field(default_factory=dict)
    revisions: dict[str, list[SpecRevision]] = field(default_factory=dict)


def load_stored_catalog(session: SyncSession, exchange: ExchangeEnum, now: datetime) -> None:
    """Read the open rows of one venue. Call it once, right after the catalog lock.

    Nothing is read if a row of the venue starts or ends after the time of the update.
    The open row is then not what the locked lookup finds, and that one has to decide.

    Args:
        session: The updater transaction's session.
        exchange: Venue whose catalog is updated.
        now: Business time of the update.
    """
    listed = select(SymbolExchangeCapability.symbol_public_id).where(
        SymbolExchangeCapability.exchange == exchange,
        where_open_version(SymbolExchangeCapability),
    )
    traded = select(Instrument.public_id).where(
        Instrument.exchange == exchange, where_open_version(Instrument)
    )
    of_venue: dict[type[TemporalMixin], ColumnElement[bool]] = {
        Symbol: Symbol.public_id.in_(listed),
        SymbolAlias: SymbolAlias.exchange == exchange,
        SymbolExchangeCapability: SymbolExchangeCapability.exchange == exchange,
        Instrument: Instrument.exchange == exchange,
        InstrumentSpec: InstrumentSpec.instrument_public_id.in_(traded),
        InstrumentOrderCapability: InstrumentOrderCapability.exchange == exchange,
    }
    if _reaches_beyond(session, of_venue, now):
        logger.warning(
            "Stored rows of {} start or end after this update, looking up every row", exchange
        )
        return
    catalog = _StoredCatalog()
    for model, columns in _NATURAL_KEYS.items():
        stored = select(model).where(where_open_version(model), of_venue[model])
        for row in session.execute(stored).scalars().all():
            catalog.rows[model, tuple(getattr(row, column) for column in columns)] = row
            if isinstance(row, SymbolAlias):
                catalog.aliases[row.channel, row.exchange_symbol] = row
    rates = select(FundingRate).where(
        where_open_version(FundingRate),
        FundingRate.instrument_public_id.in_(traded),
        FundingRate.exchange == exchange,
        FundingRate.rate_type == "spot_margin_rollover",
    )
    by_instrument: dict[str, list[FundingRate]] = {}
    for rate in session.execute(rates).scalars().all():
        by_instrument.setdefault(rate.instrument_public_id, []).append(rate)
    catalog.rollover_rates.update(by_instrument)
    session.info[_SESSION_KEY] = catalog


def _reaches_beyond(
    session: SyncSession, of_venue: Mapping[type[TemporalMixin], ColumnElement[bool]], now: datetime
) -> bool:
    """Tell whether a stored row starts or ends after this time.

    The margin rates aren't asked, because their table is large and has no index for this.
    They change together with the specification of their instrument, which is asked.
    """
    later = [
        select(model.timestamp)
        .where(
            of_this_venue,
            or_(model.timestamp > now, and_(model.known_to > now, ~where_open_version(model))),
        )
        .exists()
        for model, of_this_venue in of_venue.items()
    ]
    return session.execute(select(literal(True)).where(or_(*later))).first() is not None


def _catalog_of(session: Any) -> _StoredCatalog | None:
    """Return what was read for this session, if anything."""
    info = getattr(session, "info", None)
    catalog = info.get(_SESSION_KEY) if isinstance(info, dict) else None
    return cast(_StoredCatalog | None, catalog)


def upsert_unless_stored[RowT: Base](
    session: Any, spec: Scd2UpsertSpec[RowT], *key: str
) -> Scd2UpsertOutcome[RowT]:
    """Leave a row alone that already says what the venue says, otherwise upsert it.

    Args:
        session: The updater transaction's session.
        spec: The upsert, whose ``decide`` returns None for an unchanged row.
        key: Natural key of the row, in the order of its model's columns.

    Returns:
        ``unchanged`` with the stored row, or the outcome of the locked upsert.
    """
    catalog = _catalog_of(session)
    row = catalog.rows.get((spec.model, key)) if catalog is not None else None
    if row is not None and is_open_ended_version(row.known_to):
        stored = cast(RowT, row)
        if spec.decide(stored) is None:
            return Scd2UpsertOutcome(outcome="unchanged", row=stored)
    return upsert_scd2_sync(session, spec)


def revise_spec_at_the_end(session: Any, revision: SpecRevision) -> None:
    """Let a specification wait for :func:`revise_waiting_specs`.

    It is written at once if nothing was read for this session.

    Args:
        session: The updater transaction's session.
        revision: What the venue says about one instrument.
    """
    catalog = _catalog_of(session)
    if catalog is None:
        revision.write(session)
    else:
        catalog.revisions.setdefault(revision.instrument_public_id, []).append(revision)


def revise_waiting_specs(session: Any) -> None:
    """Compare and write all specifications of this update, in few statements.

    A venue may list an instrument more than once. Each time gets a turn of its own, so
    that it finds what the one before has written.

    Args:
        session: The updater transaction's session.
    """
    catalog = _catalog_of(session)
    if catalog is None:
        return
    for turn in zip_longest(*catalog.revisions.values()):
        revisions = [revision for revision in turn if revision is not None]
        for batch in batched(revisions, _SPECS_PER_STATEMENT, strict=False):
            _revise_specs(session, batch)


def _revise_specs(session: SyncSession, revisions: Sequence[SpecRevision]) -> None:
    """Lock the open specifications of different instruments, and write what differs.

    A version that somebody replaces while this waits for its lock is missing in the
    answer, and so is one that never existed. Those are then looked up on their own, like
    everything that differs.
    """
    open_specs = (
        select(InstrumentSpec)
        .where(
            where_open_version(InstrumentSpec),
            InstrumentSpec.instrument_public_id.in_(
                [revision.instrument_public_id for revision in revisions]
            ),
        )
        .order_by(InstrumentSpec.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    found = session.execute(open_specs).scalars().all()
    stored = {spec.instrument_public_id: spec for spec in found}
    seen: list[SpecObservationSpanTarget] = []
    for revision in revisions:
        spec = stored.get(revision.instrument_public_id)
        if spec is None or not _instrument_spec_values_equal(
            spec, asdict(wanted := revision.resolve_spec(spec))
        ):
            revision.write(session)
        elif wanted.spec_observed_at is not None:
            session_id, sequence_id, _ = revision.provenance
            seen.append(_spec_span_target(spec, wanted.spec_observed_at, session_id, sequence_id))
    if seen:
        _record_observations(session, seen)


def _record_observations(session: SyncSession, seen: Sequence[SpecObservationSpanTarget]) -> None:
    """Store when these open and locked specifications were seen.

    One statement extends all spans that end at the same time, so they share the sequence
    number of the last one.
    """
    latest = _latest_spans(session, [target.instrument_public_id for target in seen])
    opened: list[SpecObservationSpanTarget] = []
    extended: dict[datetime, dict[int, SpecObservationSpanTarget]] = {}
    for target in seen:
        span = latest.get(
            (target.instrument_public_id, target.spec_public_id, target.spec_timestamp)
        )
        write = decide_observation_span_write(span, target.observed_at)
        if write == "insert":
            opened.append(target)
        elif span is not None and write == "extend":
            extended.setdefault(target.observed_at, {})[span["id"]] = target
    if opened:
        session.execute(
            insert(InstrumentSpecObservationSpan),
            [
                {
                    "instrument_public_id": target.instrument_public_id,
                    "spec_public_id": target.spec_public_id,
                    "spec_timestamp": target.spec_timestamp,
                    "spec_version": target.spec_version,
                    "first_observed_at": target.observed_at,
                    "last_observed_at": target.observed_at,
                    "session_id": target.session_id,
                    "sequence_id": target.sequence_id,
                }
                for target in opened
            ],
        )
    for observed_at, targets in extended.items():
        last = max(targets.values(), key=lambda target: target.sequence_id)
        session.execute(
            update(InstrumentSpecObservationSpan)
            .where(InstrumentSpecObservationSpan.id.in_(targets))
            .values(
                last_observed_at=observed_at,
                session_id=last.session_id,
                sequence_id=last.sequence_id,
            )
            .execution_options(synchronize_session=False)
        )


def _latest_spans(
    session: SyncSession, instruments: Sequence[str]
) -> dict[SpecVersionKey, InstrumentSpecObservationSpanRow]:
    """Read the latest observation span of each of these instruments' open specification."""
    age = func.row_number().over(
        partition_by=InstrumentSpec.id,
        order_by=(
            InstrumentSpecObservationSpan.last_observed_at.desc(),
            InstrumentSpecObservationSpan.id.desc(),
        ),
    )
    by_age = (
        select(InstrumentSpecObservationSpan.id, age.label("age"))
        .join(
            InstrumentSpec,
            and_(
                InstrumentSpecObservationSpan.instrument_public_id
                == InstrumentSpec.instrument_public_id,
                InstrumentSpecObservationSpan.spec_public_id == InstrumentSpec.public_id,
                InstrumentSpecObservationSpan.spec_timestamp == InstrumentSpec.timestamp,
            ),
        )
        .where(
            where_open_version(InstrumentSpec),
            InstrumentSpec.instrument_public_id.in_(instruments),
        )
        .subquery()
    )
    latest = (
        select(InstrumentSpecObservationSpan)
        .join(by_age, by_age.c.id == InstrumentSpecObservationSpan.id)
        .where(by_age.c.age == 1)
        .with_for_update(of=InstrumentSpecObservationSpan)
        .execution_options(populate_existing=True)
    )
    spans = [span_row_from_orm(span) for span in session.execute(latest).scalars().all()]
    return {
        (span["instrument_public_id"], span["spec_public_id"], span["spec_timestamp"]): span
        for span in spans
    }


def another_symbol_may_hold(
    session: Any, channel: str, exchange_symbol: str, symbol_public_id: str
) -> bool:
    """Tell whether an alias string may still belong to another symbol.

    This knows the aliases of earlier runs. A string that was written in this run is
    not here, the run's own claims have to refuse a second owner.

    Args:
        session: The updater transaction's session.
        channel: Alias channel.
        exchange_symbol: The alias string.
        symbol_public_id: Symbol that is about to get the string.

    Returns:
        False when it was free or already belonged to the symbol. True when another
        symbol holds it or nothing was read.
    """
    catalog = _catalog_of(session)
    if catalog is None:
        return True
    alias = catalog.aliases.get((channel, exchange_symbol))
    return (
        alias is not None
        and alias.symbol_public_id != symbol_public_id
        and is_open_ended_version(alias.known_to)
    )


def stored_rollover_rates(session: Any, instrument_public_id: str) -> list[FundingRate] | None:
    """Return the open spot margin rollover rates of an instrument.

    Args:
        session: The updater transaction's session.
        instrument_public_id: Instrument to look up.

    Returns:
        The stored rates that this run has not closed. None when nothing was read or this
        run has added some, so the caller has to look them up.
    """
    catalog = _catalog_of(session)
    rates = catalog.rollover_rates.get(instrument_public_id, []) if catalog is not None else None
    if rates is None:
        return None
    return [rate for rate in rates if is_open_ended_version(rate.known_to)]


def forget_rollover_rates(session: Any, instrument_public_id: str) -> None:
    """Let the rates of an instrument be looked up, because this run is adding some.

    Args:
        session: The updater transaction's session.
        instrument_public_id: Instrument that gets new rates.
    """
    catalog = _catalog_of(session)
    if catalog is not None:
        catalog.rollover_rates[instrument_public_id] = None
